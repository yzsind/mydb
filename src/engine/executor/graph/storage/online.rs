//! Graph DDL orchestration. Candidates are ordinary durable rows hidden by
//! their descriptor state; only the last small tail shares publication.
use super::*;
use crate::storage::GraphDdlStep;

#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub(super) enum ObjectState {
    Building,
    Public,
    Failed,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PropertyDescriptor {
    pub version: u16,
    pub generation: u64,
    pub state: ObjectState,
    pub spec: PropertyIndex,
}

pub(super) fn decode_property_descriptor(
    value: &Value,
    generation: u64,
) -> Result<PropertyDescriptor, QueryError> {
    let descriptor: PropertyDescriptor = serde_json::from_value(Json::Object(payload(value)?))
        .map_err(|_| invalid("Invalid graph property index descriptor"))?;
    if descriptor.version != crate::storage::format_versions::GRAPH_STORAGE_VERSION
        || descriptor.generation != generation
    {
        return Err(invalid(
            "Unsupported graph property index format or generation",
        ));
    }
    Ok(descriptor)
}

pub(in crate::engine::executor::graph) fn build_online(
    db: &Arc<Database>,
    table: Arc<TableSchema>,
    command: Command,
    connection: u64,
) -> Result<(), QueryError> {
    let (name, index, projection) = match command {
        Command::CreateIndex { name, spec, .. } => (name, Some(spec), None),
        Command::CreateProjection { name, spec, .. } => (name, None, Some(spec)),
        _ => unreachable!(),
    };
    if let Some(spec) = &index {
        token(&spec.label)?;
    }
    if let Some(spec) = &projection {
        token(&spec.label)?;
        if spec.fields.is_empty()
            || spec.fields.len() > 32
            || spec.fields.iter().collect::<HashSet<_>>().len() != spec.fields.len()
        {
            return Err(invalid("Graph projections require 1 to 32 distinct fields"));
        }
    }
    token(&name)?;
    let mut owner = None;
    let mut validation = property::PropertyValidation::default();
    let mut members = None;
    db.build_graph_online(
        &table,
        connection,
        if index.is_some() {
            "GRAPH_INDEX"
        } else {
            "GRAPH_PROJECTION"
        },
        name.clone(),
        index.is_some() || projection.as_ref().is_some_and(|spec| spec.node),
        |txn, step| {
            let store = GraphStore::new_internal(db, table.clone(), txn)?;
            match step {
                GraphDdlStep::Prepare => {
                    let data = if let Some(spec) = &index {
                        serde_json::to_value(PropertyDescriptor {
                            version: crate::storage::format_versions::GRAPH_STORAGE_VERSION,
                            generation: table.active_generation,
                            state: ObjectState::Building,
                            spec: spec.clone(),
                        })
                    } else {
                        serde_json::to_value(packed::Descriptor {
                            version: crate::storage::format_versions::GRAPH_STORAGE_VERSION,
                            generation: table.active_generation,
                            state: ObjectState::Building,
                            spec: projection.clone().unwrap(),
                        })
                    }
                    .map_err(|_| invalid("Invalid graph access path descriptor"))?;
                    owner = Some(
                        store
                            .insert_row(vec![
                                Value::Null,
                                Value::UInt(if index.is_some() { INDEX } else { DEFINITION }),
                                Value::UInt(0),
                                Value::UInt(0),
                                Value::Bytes(token(&name)?),
                                json(data),
                            ])
                            .map_err(|error| {
                                if error.is(crate::error::catalog::ER_DUP_ENTRY) {
                                    error.with_message(format!(
                                        "Graph {} '{name}' already exists",
                                        if index.is_some() {
                                            "index"
                                        } else {
                                            "projection"
                                        }
                                    ))
                                } else {
                                    error
                                }
                            })?,
                    );
                }
                GraphDdlStep::Backfill {
                    source,
                    first,
                    last,
                } => {
                    let reader = GraphStore::new_internal(db, table.clone(), source)?;
                    let owner = owner.unwrap();
                    let label = index.as_ref().map(|spec| spec.label.as_str()).or_else(|| {
                        projection
                            .as_ref()
                            .filter(|spec| spec.node)
                            .map(|spec| spec.label.as_str())
                    });
                    if members.is_none() {
                        if let Some(label) = label {
                            members = Some(reader.snapshot_label_members(label)?);
                        }
                    }
                    if let Some(spec) = &projection {
                        return store.backfill_projection_range(
                            owner.id,
                            spec,
                            &reader,
                            members.as_ref(),
                            first,
                            last,
                        );
                    }
                    let spec = index.as_ref().unwrap();
                    let mut rows = Vec::new();
                    let mut count = 0;
                    let mut charge = super::super::super::mem_budget::ScopedCharge::for_budget(
                        super::super::super::mem_budget::current_budget(),
                    );
                    db.scan_rows_columns_storage_streaming_range_with_ids(
                        &table,
                        table.id,
                        source,
                        &[ID, ROLE, PAYLOAD],
                        first,
                        last,
                        |rid, values| {
                            if uint(&values[1])? != NODE {
                                return Ok(());
                            }
                            count += 1;
                            let node = ElementRef {
                                id: uint(&values[0])?,
                                role: NODE,
                                row: rid,
                            };
                            if !members.as_ref().unwrap().contains(node.id) {
                                return Ok(());
                            }
                            if let Some((key, location)) =
                                property::property_entry_value(node, spec, &values[2])?
                            {
                                let row = vec![
                                    Value::Null,
                                    Value::UInt(PROPERTY_ENTRY),
                                    Value::UInt(node.id),
                                    Value::UInt(owner.id),
                                    key,
                                    location,
                                    Value::Null,
                                    Value::Null,
                                    Value::Null,
                                ];
                                charge.add(
                                    super::super::super::mem_budget::estimate_row_bytes(&row)
                                        .saturating_mul(2),
                                )?;
                                rows.push(row);
                            }
                            Ok(())
                        },
                    )?;
                    store.insert_derived_rows(rows)?;
                    return Ok(count);
                }
                GraphDdlStep::Replay { source, elements } => {
                    let reader = GraphStore::new_internal(db, table.clone(), source)?;
                    for &(rid, id) in elements {
                        crate::engine::cancel::check_cancelled()?;
                        let live = reader
                            .read_at(rid, source)?
                            .map(|row| element(&row))
                            .transpose()?
                            .filter(|e| e.id == id);
                        if let Some(spec) = &index {
                            let value = live
                                .map(|node| reader.candidate_property_value(node, spec))
                                .transpose()?
                                .flatten();
                            store.replace_property_entry(
                                owner.unwrap().id,
                                id,
                                value,
                                &mut validation,
                            )?;
                        } else {
                            let element = live.unwrap_or(ElementRef {
                                id,
                                role: NODE,
                                row: rid,
                            });
                            store.sync_projection_owner(
                                owner.unwrap().id,
                                projection.as_ref().unwrap(),
                                element,
                                live.map(|_| &reader),
                            )?;
                        }
                    }
                }
                GraphDdlStep::Validate => {
                    if index.is_some() {
                        store.initialize_property_validation(
                            owner.unwrap().id,
                            &mut validation,
                            index.as_ref().unwrap().unique,
                        )?;
                    }
                }
                GraphDdlStep::Check => {
                    if let Some(spec) = &index {
                        store.check_property_validation(
                            &Definition {
                                element: owner.unwrap(),
                                spec: spec.clone(),
                            },
                            &validation,
                        )?;
                    }
                }
                GraphDdlStep::Publish | GraphDdlStep::Abort => {
                    if let Some(owner) = owner {
                        let state = if matches!(step, GraphDdlStep::Publish) {
                            ObjectState::Public
                        } else {
                            ObjectState::Failed
                        };
                        db.update_row_by_id(txn, &table, owner.row, |values| {
                            let mut updated = values.to_vec();
                            let mut descriptor = payload(&values[PAYLOAD])?;
                            descriptor.insert("state".into(), serde_json::to_value(state).unwrap());
                            updated[PAYLOAD] = json(Json::Object(descriptor));
                            Ok(updated)
                        })?;
                    }
                }
                GraphDdlStep::Cleanup => {
                    if let Some(owner) = owner {
                        let deleted = store.cleanup_object_rows(owner.id, index.is_some(), 256)?;
                        if deleted != 0 {
                            return Ok(deleted);
                        }
                        store.delete_row(owner.row)?;
                    }
                }
            }
            Ok(0)
        },
    )
    .map_err(|error| {
        error.with_diagnostic(
            "graph.online-ddl",
            format!(
                "Graph {}.{} object '{}'",
                table.database,
                table
                    .name
                    .strip_prefix(crate::graph::TABLE_PREFIX)
                    .unwrap_or(&table.name),
                name
            ),
        )
    })
}

impl GraphStore<'_> {
    pub(super) fn cleanup_object_rows(
        &self,
        owner: u64,
        index: bool,
        limit: usize,
    ) -> Result<u64, QueryError> {
        let mut removed = 0;
        for index in if index {
            vec![property::PROPERTY_NODE]
        } else {
            vec![PROJECTION_BLOCK, "g_projection_delta"]
        } {
            let bound = Some(IndexBound {
                key: IndexKey(smallvec![KeyPart::UInt(owner)]),
                inclusive: true,
            });
            let mut cursor = self.db.range_index_snapshot_cursor(
                &self.table,
                self.index(index),
                bound.clone(),
                bound,
                self.current(),
            )?;
            loop {
                let (entries, _) = cursor.next_leaf_chunk(limit)?;
                if entries.is_empty() {
                    break;
                }
                for (_, rid) in entries {
                    if self.read_at(rid, self.current())?.is_some() && self.delete_row(rid)? {
                        removed += 1;
                    }
                    if removed >= limit as u64 {
                        return Ok(removed);
                    }
                }
            }
        }
        Ok(removed)
    }
}
