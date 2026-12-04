//! Statement-owned effects survive nesting and deferred cursor consumption.
use super::error;
use crate::{
    engine::{
        api::{QueryResponse, ResultCursor, SqlWarnings},
        expr::SessionExprInfo,
    },
    storage::Database,
    types::{QueryError, Value},
};
use std::{
    cell::RefCell,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};
#[derive(Default)]
pub(crate) struct Effects {
    pub attempts: AtomicUsize,
    pub outputs: std::sync::Mutex<Vec<super::runtime::Memory>>,
    pub ai_calls: parking_lot::Mutex<Option<crate::engine::ai::runtime::CallScope>>,
    ai_attempts: AtomicUsize,
    ai_view_identities: parking_lot::Mutex<Vec<AiIdentity>>,
}
pub(crate) type AiIdentity = (String, crate::engine::auth::AuthorizationContext);
#[derive(Clone)]
pub(crate) struct Context {
    pub db: Arc<Database>,
    pub effects: Arc<Effects>,
    generic_ai: bool,
}
struct Frame {
    db: Arc<Database>,
    effects: Option<Arc<Effects>>,
    generic_ai: bool,
}
thread_local! {static CURRENT:RefCell<Option<Frame>>=const {RefCell::new(None)};}
pub(crate) struct Guard {
    previous: Option<Frame>,
    installed: bool,
}
impl Drop for Guard {
    fn drop(&mut self) {
        if self.installed {
            CURRENT.with(|c| *c.borrow_mut() = self.previous.take());
        }
    }
}
/// Ordinary SQL installs only an Arc reference; effects allocate on first use.
pub(crate) fn enter(db: &Arc<Database>) -> Guard {
    if CURRENT.with(|c| c.borrow().as_ref().is_some_and(|s| Arc::ptr_eq(&s.db, db))) {
        return Guard {
            previous: None,
            installed: false,
        };
    }
    let previous = CURRENT.with(|c| {
        c.replace(Some(Frame {
            db: db.clone(),
            effects: None,
            generic_ai: false,
        }))
    });
    Guard {
        previous,
        installed: true,
    }
}
/// A protocol batch has separate top-level statements. Nested stored-program
/// statements continue to inherit their caller's scope through enter().
pub(crate) fn fresh_statement() -> Guard {
    let next = CURRENT.with(|c| {
        c.borrow().as_ref().map(|f| Frame {
            db: f.db.clone(),
            effects: f.effects.as_ref().map(|_| Arc::new(Effects::default())),
            generic_ai: false,
        })
    });
    let Some(next) = next else {
        return Guard {
            previous: None,
            installed: false,
        };
    };
    let previous = CURRENT.with(|c| c.replace(Some(next)));
    Guard {
        previous,
        installed: true,
    }
}
pub(crate) fn current() -> Result<Context, QueryError> {
    CURRENT.with(|c| {
        let mut c = c.borrow_mut();
        let f = c.as_mut().ok_or_else(|| {
            error(
                "ER_HTTP_UNSUPPORTED_CONTEXT",
                "HTTP requires an owning SQL statement",
            )
        })?;
        Ok(Context {
            db: f.db.clone(),
            effects: f
                .effects
                .get_or_insert_with(|| Arc::new(Effects::default()))
                .clone(),
            generic_ai: f.generic_ai,
        })
    })
}
pub(crate) fn activate() {
    CURRENT.with(|c| {
        if let Some(f) = c.borrow_mut().as_mut() {
            f.effects
                .get_or_insert_with(|| Arc::new(Effects::default()));
        }
    });
}
pub(crate) fn capture() -> Option<Context> {
    CURRENT.with(|c| {
        c.borrow().as_ref().and_then(|f| {
            f.effects.as_ref().map(|effects| Context {
                db: f.db.clone(),
                effects: effects.clone(),
                generic_ai: f.generic_ai,
            })
        })
    })
}
pub(crate) fn enter_context(ctx: Option<&Context>) -> Guard {
    match ctx {
        Some(ctx) => install(ctx.clone()),
        None => Guard {
            previous: None,
            installed: false,
        },
    }
}
pub(crate) fn sent() -> bool {
    CURRENT.with(|c| {
        c.borrow()
            .as_ref()
            .and_then(|c| c.effects.as_ref())
            .is_some_and(|e| e.attempts.load(Ordering::Acquire) > 0)
    })
}
pub(crate) fn generic_ai() -> bool {
    CURRENT.with(|c| c.borrow().as_ref().is_some_and(|f| f.generic_ai))
}
pub(crate) fn enter_generic_ai() -> Result<Guard, QueryError> {
    let mut ctx = current()?;
    ctx.generic_ai = true;
    Ok(install(ctx))
}
pub(crate) fn bind_ai_view(identity: AiIdentity) -> Result<u64, QueryError> {
    let ctx = current()?;
    let mut bindings = ctx.effects.ai_view_identities.lock();
    if let Some(slot) = bindings.iter().position(|bound| *bound == identity) {
        return Ok(slot as u64);
    }
    let slot = bindings.len() as u64;
    bindings.push(identity);
    Ok(slot)
}
impl Context {
    pub(crate) fn ai_view_identity(&self, slot: u64) -> Option<AiIdentity> {
        self.effects
            .ai_view_identities
            .lock()
            .get(usize::try_from(slot).ok()?)
            .cloned()
    }
}
pub(crate) fn mark_ai_attempted() {
    CURRENT.with(|c| {
        if let Some(effects) = c.borrow().as_ref().and_then(|f| f.effects.as_ref()) {
            effects.ai_attempts.fetch_add(1, Ordering::AcqRel);
        }
    });
}
pub(crate) fn ai_attempted() -> bool {
    ai_attempts() != 0
}
pub(crate) fn ai_attempts() -> usize {
    CURRENT.with(|c| {
        c.borrow()
            .as_ref()
            .and_then(|f| f.effects.as_ref())
            .map_or(0, |e| e.ai_attempts.load(Ordering::Acquire))
    })
}
fn install(ctx: Context) -> Guard {
    let previous = CURRENT.with(|c| {
        c.replace(Some(Frame {
            db: ctx.db,
            effects: Some(ctx.effects),
            generic_ai: ctx.generic_ai,
        }))
    });
    Guard {
        previous,
        installed: true,
    }
}
pub(crate) fn wrap_response(response: QueryResponse) -> QueryResponse {
    wrap_external_response(response, true)
}
pub(crate) fn wrap_ai_response(response: QueryResponse) -> QueryResponse {
    wrap_external_response(response, false)
}
fn wrap_external_response(response: QueryResponse, http: bool) -> QueryResponse {
    let QueryResponse::StreamingResultSet(mut stream) = response else {
        return response;
    };
    if let (Ok(ctx), Some(info)) = (current(), crate::engine::expr::current_session_expr_info()) {
        stream.cursor = Box::new(HttpCursor {
            inner: stream.cursor,
            ctx,
            info,
            http,
        });
    }
    QueryResponse::StreamingResultSet(stream)
}
struct HttpCursor {
    inner: Box<dyn ResultCursor>,
    ctx: Context,
    info: SessionExprInfo,
    http: bool,
}
impl std::fmt::Debug for HttpCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HttpCursor([redacted])")
    }
}
impl ResultCursor for HttpCursor {
    fn external_io(&self) -> bool {
        true
    }
    fn external_http_io(&self) -> bool {
        self.http
    }
    fn next_row(&mut self) -> Result<Option<Vec<Value>>, QueryError> {
        self.ctx
            .effects
            .outputs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        let _guard = install(self.ctx.clone());
        let _serial = crate::planner::force_serial_scope();
        crate::engine::expr::with_session_expr_info_snapshot(self.info.clone(), || {
            self.inner.next_row()
        })
    }
    fn take_warnings(&mut self) -> SqlWarnings {
        self.inner.take_warnings()
    }
}
