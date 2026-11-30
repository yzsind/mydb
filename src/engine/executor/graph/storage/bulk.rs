use super::*;
use crate::graph::{GraphImportIndex, GraphImportInput, GraphImportStatistics};
use crate::storage::{
    CompiledIndexKeyProgram, LoadDataIndexKeyBatch, ShadowGenerationBuilder, ShadowHeapAppender,
};
use serde::Deserialize;
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Mutex};
use std::time::Instant;

const BATCH_ROWS: usize = 4096;
const BATCH_BYTES: usize = 2 * 1024 * 1024;
const MAX_RECORD_BYTES: usize = 16 * 1024 * 1024;
type GraphRow = [Value; PROPERTY_KEYS + 1];
const IMPORT_ROLE_COUNT: usize = INDEX as usize + 1;

struct ImportIndex {
    program: CompiledIndexKeyProgram,
    member_by_role: Option<u8>,
    multi_valued: bool,
    binary_expansion: Option<(usize, SmallVec<[usize; 4]>)>,
    adjacency: Option<[usize; 4]>,
    range_property: Option<String>,
}

fn prepare_indexes(table: &TableSchema) -> Result<Vec<ImportIndex>, QueryError> {
    table
        .indexes
        .iter()
        .map(|index| {
            let member_by_role = if let Some(predicate) = &index.predicate {
                // The graph's partial indexes depend only on the role. Evaluate
                // their durable SQL predicates once per role, with the catalog
                // evaluator, before the parallel encoder reads any input.
                if predicate
                    .referenced_columns
                    .iter()
                    .all(|name| table.column_index(name).is_ok_and(|column| column == ROLE))
                {
                    let mut members = 0;
                    let mut row: GraphRow = std::array::from_fn(|_| Value::Null);
                    for role in 0..IMPORT_ROLE_COUNT {
                        row[ROLE] = Value::UInt(role as u64);
                        if table.index_contains_row(index, &row)? {
                            members |= 1 << role;
                        }
                    }
                    Some(members)
                } else {
                    None
                }
            } else {
                Some((1 << IMPORT_ROLE_COUNT) - 1)
            };
            let program = if member_by_role.is_some() {
                CompiledIndexKeyProgram::compile_member_encoder(table, index)?
            } else {
                CompiledIndexKeyProgram::compile(table, index)?
            };
            let array_column = match index.name.as_str() {
                NODE_UNIQUE => Some(UNIQUE_KEYS),
                NODE_PROPERTY => Some(PROPERTY_KEYS),
                _ => None,
            };
            let binary_expansion = if let Some(column) = array_column.filter(|_| {
                index.has_multi_valued_parts()
                    && program.supports_binary_with_unsigned_suffix(index.columns.len() - 1)
            }) {
                let suffix = index.columns[1..]
                    .iter()
                    .map(|name| table.column_index(name))
                    .collect::<Result<SmallVec<_>, _>>()?;
                Some((column, suffix))
            } else {
                None
            };
            Ok(ImportIndex {
                program,
                member_by_role,
                multi_valued: index.has_multi_valued_parts(),
                binary_expansion,
                range_property: index
                    .name
                    .starts_with("g_range_")
                    .then(|| index.comment.clone()),
                adjacency: match index.name.as_str() {
                    ADJ_OUT => Some([ROLE, A, B, ID]),
                    ADJ_IN => Some([ROLE, B, A, ID]),
                    _ => None,
                },
            })
        })
        .collect()
}

fn index_keys(
    table: &TableSchema,
    indexes: &[ImportIndex],
    rows: &[GraphRow],
    roles: u8,
    edge_codes: Option<&[u64]>,
) -> Result<Vec<LoadDataIndexKeyBatch>, QueryError> {
    indexes
        .iter()
        .map(|index| {
            if index
                .member_by_role
                .is_some_and(|members| members & roles == 0)
            {
                return Ok(LoadDataIndexKeyBatch::EncodedOrder {
                    rows: rows.len(),
                    arena: Vec::new(),
                    slots: Vec::new(),
                });
            }
            if let Some(field) = &index.range_property {
                let mut keys = Vec::new();
                if roles & ((1 << DIRECTED) | (1 << UNDIRECTED)) != 0 {
                    for (slot, row) in rows.iter().enumerate() {
                        if !matches!(row[ROLE], Value::UInt(DIRECTED | UNDIRECTED)) {
                            continue;
                        }
                        let Value::Json(bytes) = &row[PAYLOAD] else {
                            continue;
                        };
                        if crate::engine::json::JsonbRef::new(bytes)?
                            .get(field)
                            .is_some_and(|v| {
                                matches!(
                                    v.type_name(),
                                    "INTEGER" | "UNSIGNED INTEGER" | "DOUBLE" | "DECIMAL"
                                )
                            })
                        {
                            keys.push((slot, index.program.encode_known_member(table, row)?));
                        }
                    }
                }
                return Ok(LoadDataIndexKeyBatch::EncodedMembers {
                    rows: rows.len(),
                    keys,
                });
            }
            if let Some([role, from, to, id]) = index.adjacency {
                let entries = rows.len() * edge_codes.map_or(1, <[u64]>::len);
                let mut arena = Vec::with_capacity(entries * 5 * (1 + std::mem::size_of::<u64>()));
                let mut slots = Vec::with_capacity(entries);
                for (slot, row) in rows.iter().enumerate() {
                    let mut key = [
                        uint(&row[role])?,
                        uint(&row[from])?,
                        0,
                        uint(&row[to])?,
                        uint(&row[id])?,
                    ];
                    let mut append = |code| {
                        key[2] = code;
                        CompiledIndexKeyProgram::append_unsigned_order(&key, &mut arena);
                        slots.push((slot, arena.len(), false));
                    };
                    if let Some(codes) = edge_codes {
                        codes.iter().copied().for_each(&mut append);
                    } else {
                        for code in edge_label_codes(&row[LABELS])? {
                            append(code?);
                        }
                    }
                }
                return Ok(LoadDataIndexKeyBatch::EncodedOrder {
                    rows: rows.len(),
                    arena,
                    slots,
                });
            }
            if let Some((column, suffix)) = &index.binary_expansion {
                let mut arena = Vec::new();
                let mut slots = Vec::new();
                for (slot, row) in rows.iter().enumerate() {
                    if matches!(row[*column], Value::Null) {
                        continue;
                    }
                    let suffix = suffix
                        .iter()
                        .map(|&field| uint(&row[field]))
                        .collect::<Result<SmallVec<[u64; 4]>, _>>()?;
                    for key in key_array(&row[*column])? {
                        CompiledIndexKeyProgram::append_binary_with_unsigned_suffix_order(
                            key?.as_bytes(),
                            &suffix,
                            &mut arena,
                        );
                        slots.push((slot, arena.len(), false));
                    }
                }
                return Ok(LoadDataIndexKeyBatch::EncodedOrder {
                    rows: rows.len(),
                    arena,
                    slots,
                });
            }
            if let Some(key_width) = index.program.fixed_key_width() {
                let mut keys = Vec::with_capacity(rows.len() * key_width);
                for row in rows {
                    index.program.encode_fixed_values_into(row, &mut keys)?;
                }
                return Ok(LoadDataIndexKeyBatch::EncodedFixed { key_width, keys });
            }
            if let Some(members) = index
                .member_by_role
                .as_ref()
                .filter(|_| index.program.supports_direct_member_order())
            {
                let mut arena = Vec::with_capacity(rows.len() * 24);
                let mut slots = Vec::with_capacity(rows.len() / 2);
                for (slot, row) in rows.iter().enumerate() {
                    if members & (1 << uint(&row[ROLE])?) != 0 {
                        let has_null = index.program.append_known_member_order(row, &mut arena)?;
                        slots.push((slot, arena.len(), has_null));
                    }
                }
                return Ok(LoadDataIndexKeyBatch::EncodedOrder {
                    rows: rows.len(),
                    arena,
                    slots,
                });
            }
            let mut keys = Vec::with_capacity(rows.len() / 2);
            for (slot, row) in rows.iter().enumerate() {
                if let Some(members) = &index.member_by_role {
                    if members & (1 << uint(&row[ROLE])?) == 0 {
                        continue;
                    }
                    if !index.multi_valued {
                        keys.push((slot, index.program.encode_known_member(table, row)?));
                        continue;
                    }
                }
                keys.extend(
                    index
                        .program
                        .encode_row(table, row)?
                        .into_iter()
                        .map(|key| (slot, key)),
                );
            }
            Ok(LoadDataIndexKeyBatch::EncodedMembers {
                rows: rows.len(),
                keys,
            })
        })
        .collect()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    database: String,
    graph: String,
    delimiter: char,
    nodes: Vec<NodeInput>,
    #[serde(default)]
    edges: Vec<EdgeInput>,
    #[serde(default)]
    indexes: Vec<NamedIndex>,
    #[serde(default)]
    edge_ranges: Vec<super::edge_range::EdgeRange>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Source {
    path: PathBuf,
    #[serde(default)]
    labels: Vec<String>,
    label_column: Option<LabelColumn>,
    #[serde(default)]
    properties: Vec<PropertyColumn>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LabelColumn {
    column: usize,
    values: std::collections::BTreeMap<String, String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PropertyColumn {
    column: usize,
    name: String,
    kind: PropertyKind,
    #[serde(default)]
    empty_as_null: bool,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum PropertyKind {
    String,
    Int64,
    UInt64,
    Float64,
    Boolean,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Endpoint {
    namespace: String,
    column: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NodeInput {
    source: Source,
    id: Endpoint,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EdgeInput {
    source: Source,
    from: Endpoint,
    to: Endpoint,
    #[serde(default)]
    undirected: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NamedIndex {
    name: String,
    spec: PropertyIndex,
}

type NodeIds = AhHashMap<Vec<u8>, u64>;
type LabelIds = std::collections::BTreeMap<Vec<u8>, u64>;

enum InputKind<'a> {
    Node(&'a Endpoint),
    Edge {
        from: (&'a Endpoint, &'a NodeIds),
        to: (&'a Endpoint, &'a NodeIds),
        undirected: bool,
    },
}

struct SourcePlan<'a> {
    source: &'a Source,
    labels: Vec<Vec<u8>>,
    extra: Option<(usize, AhHashMap<&'a [u8], Vec<u8>>)>,
    edge_labels: Value,
    edge_label_values: AhHashMap<&'a [u8], Value>,
    edge_codes: Option<SmallVec<[u64; 4]>>,
    roles: u8,
    indexes: Vec<(u64, &'a PropertyIndex)>,
    kind: InputKind<'a>,
    field_count: usize,
    stride: u64,
}

impl<'a> SourcePlan<'a> {
    fn new(
        source: &'a Source,
        kind: InputKind<'a>,
        definitions: &'a [NamedIndex],
        field_count: usize,
        dictionary: &LabelIds,
    ) -> Result<Self, QueryError> {
        let mut labels = source
            .labels
            .iter()
            .map(|name| token(name))
            .collect::<Result<Vec<_>, _>>()?;
        labels.sort_unstable();
        labels.dedup();
        let extra = source
            .label_column
            .as_ref()
            .map(|label| {
                let mut values = ah_hash_map();
                for (value, name) in &label.values {
                    values.insert(value.as_bytes(), token(name)?);
                }
                Ok::<_, QueryError>((label.column, values))
            })
            .transpose()?;
        let mut names = ah_hash_set();
        let index_position_valid = |column| column < field_count;
        if source.properties.iter().any(|prop| {
            prop.name.is_empty()
                || !names.insert(prop.name.as_str())
                || !index_position_valid(prop.column)
        }) || extra
            .as_ref()
            .is_some_and(|(column, _)| !index_position_valid(*column))
        {
            return Err(invalid("Invalid or duplicate graph import column"));
        }
        let mut indexes = Vec::new();
        match kind {
            InputKind::Node(id) => {
                if !index_position_valid(id.column) || id.namespace.is_empty() {
                    return Err(invalid("Invalid graph import node ID column or namespace"));
                }
                for (offset, index) in definitions.iter().enumerate() {
                    let spec = &index.spec;
                    let label = spec.label.as_bytes();
                    if names.contains(spec.property.as_str())
                        && (labels.iter().any(|candidate| candidate == label)
                            || extra.as_ref().is_some_and(|(_, values)| {
                                values.values().any(|candidate| candidate == label)
                            }))
                    {
                        indexes.push((offset as u64 + 1, spec));
                    }
                }
            }
            InputKind::Edge { from, to, .. } => {
                if !index_position_valid(from.0.column) || !index_position_valid(to.0.column) {
                    return Err(invalid("Invalid graph import edge endpoint column"));
                }
            }
        }
        let mut edge_labels = Value::Null;
        let mut edge_label_values = ah_hash_map();
        let mut edge_codes = None;
        let roles = match kind {
            InputKind::Node(_) => (1 << NODE) | (1 << NODE_LABEL),
            InputKind::Edge {
                undirected: true, ..
            } => 1 << UNDIRECTED,
            InputKind::Edge { .. } => 1 << DIRECTED,
        };
        let stride = if matches!(kind, InputKind::Node(_)) {
            1 + labels.len() + usize::from(extra.is_some())
        } else {
            let mut codes = labels
                .iter()
                .map(|label| dictionary[label])
                .collect::<SmallVec<[u64; 4]>>();
            if let Some(column) = &source.label_column {
                for (value, name) in &column.values {
                    let mut keys = codes.clone();
                    let code = dictionary[name.as_bytes()];
                    if let Err(position) = keys.binary_search(&code) {
                        keys.insert(position, code);
                    }
                    edge_label_values.insert(value.as_bytes(), encode_edge_label_codes(&keys));
                }
            } else {
                if codes.is_empty() {
                    codes.push(0);
                }
                edge_labels = encode_edge_label_codes(&codes);
                edge_codes = Some(codes);
            }
            1
        } as u64;
        Ok(Self {
            source,
            labels,
            extra,
            edge_labels,
            edge_label_values,
            edge_codes,
            roles,
            indexes,
            kind,
            field_count,
            stride,
        })
    }

    fn decode(
        &self,
        id: u64,
        fields: &[&[u8]],
        output: &mut Vec<GraphRow>,
        ids: &mut Vec<(Vec<u8>, u64)>,
    ) -> Result<(), QueryError> {
        if fields.len() != self.field_count {
            return Err(invalid(format!(
                "Expected {} fields, found {}",
                self.field_count,
                fields.len()
            )));
        }
        let (role, from, to) = match self.kind {
            InputKind::Node(key) => {
                let value = fields[key.column];
                if value.is_empty() {
                    return Err(invalid("Graph import node ID cannot be empty"));
                }
                ids.push((value.to_vec(), id));
                (NODE, Value::UInt(0), Value::UInt(0))
            }
            InputKind::Edge {
                from,
                to,
                undirected,
            } => {
                let resolve = |(key, ids): (&Endpoint, &NodeIds)| {
                    ids.get(fields[key.column]).copied().ok_or_else(|| {
                        invalid(format!(
                            "Graph import endpoint does not exist in namespace '{}'",
                            key.namespace
                        ))
                    })
                };
                let (mut from, mut to) = (resolve(from)?, resolve(to)?);
                if undirected && from > to {
                    std::mem::swap(&mut from, &mut to);
                }
                (
                    if undirected { UNDIRECTED } else { DIRECTED },
                    Value::UInt(from),
                    Value::UInt(to),
                )
            }
        };
        let extra = self
            .extra
            .as_ref()
            .map(|(column, values)| {
                values
                    .get(fields[*column])
                    .ok_or_else(|| invalid("Graph import has no mapping for label value"))
            })
            .transpose()?;
        let mut properties = Map::new();
        for property in &self.source.properties {
            properties.insert(
                property.name.clone(),
                property.parse(fields[property.column])?,
            );
        }
        let mut unique = Vec::new();
        let mut indexed = Vec::new();
        for (owner, spec) in &self.indexes {
            let label = spec.label.as_bytes();
            if !self.labels.iter().any(|candidate| candidate == label)
                && extra.is_none_or(|value| value != label)
            {
                continue;
            }
            if let Some(value) = properties
                .get(&spec.property)
                .filter(|value| !value.is_null())
            {
                let token = property_token(spec.kind, value)?;
                let keys = if spec.unique {
                    &mut unique
                } else {
                    &mut indexed
                };
                keys.push(property_index_key(*owner, spec.kind, &token));
            }
        }
        let properties = if properties.is_empty() {
            Value::Null
        } else {
            json(Json::Object(properties))
        };
        output.push([
            Value::UInt(id),
            Value::UInt(role),
            from,
            to,
            Value::Null,
            properties,
            if role != NODE {
                self.extra
                    .as_ref()
                    .map_or(&self.edge_labels, |(column, _)| {
                        &self.edge_label_values[fields[*column]]
                    })
                    .clone()
            } else {
                Value::Null
            },
            encode_key_array(unique),
            encode_key_array(indexed),
        ]);
        if role != NODE {
            return Ok(());
        }
        let mut next = id + 1;
        for label in self
            .labels
            .iter()
            .chain(extra.filter(|label| !self.labels.contains(label)))
        {
            output.push([
                Value::UInt(next),
                Value::UInt(NODE_LABEL),
                Value::UInt(id),
                Value::UInt(0),
                Value::Bytes(label.clone()),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ]);
            next += 1;
        }
        Ok(())
    }
}

impl PropertyColumn {
    fn parse(&self, field: &[u8]) -> Result<Json, QueryError> {
        if self.empty_as_null && field.is_empty() {
            return Ok(Json::Null);
        }
        let error = || {
            invalid(format!(
                "Invalid value for graph import property '{}'",
                self.name
            ))
        };
        let text = std::str::from_utf8(field).map_err(|_| error())?;
        Ok(match self.kind {
            PropertyKind::String => Json::String(text.to_owned()),
            PropertyKind::Int64 => Json::from(text.parse::<i64>().map_err(|_| error())?),
            PropertyKind::UInt64 => Json::from(text.parse::<u64>().map_err(|_| error())?),
            PropertyKind::Float64 => {
                let value = text.parse::<f64>().map_err(|_| error())?;
                Json::Number(serde_json::Number::from_f64(value).ok_or_else(error)?)
            }
            PropertyKind::Boolean => Json::Bool(match text {
                "true" | "1" => true,
                "false" | "0" => false,
                _ => return Err(error()),
            }),
        })
    }
}

fn fields(line: &[u8], delimiter: u8) -> impl Iterator<Item = &[u8]> {
    let line = line.strip_suffix(b"\n").unwrap_or(line);
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    line.split(move |byte| *byte == delimiter)
}

fn io_error(path: &Path, err: std::io::Error) -> QueryError {
    invalid(format!("{}: {err}", path.display()))
}

fn read_line(
    reader: &mut impl BufRead,
    line: &mut Vec<u8>,
    path: &Path,
) -> Result<usize, QueryError> {
    let bytes = reader
        .take(MAX_RECORD_BYTES as u64 + 1)
        .read_until(b'\n', line)
        .map_err(|err| io_error(path, err))?;
    if bytes > MAX_RECORD_BYTES {
        return Err(invalid(format!(
            "{}: graph import record exceeds 16 MiB",
            path.display()
        )));
    }
    Ok(bytes)
}

fn estimate_index_sizes(
    directory: &Path,
    manifest: &Manifest,
    table: &TableSchema,
    indexes: &[ImportIndex],
    dictionary: &LabelIds,
) -> Option<Vec<usize>> {
    let mut sizes = vec![0usize; indexes.len()];
    let sources = manifest
        .nodes
        .iter()
        .map(|node| (&node.source, &node.id, None))
        .chain(
            manifest
                .edges
                .iter()
                .map(|edge| (&edge.source, &edge.from, Some(edge))),
        );
    for (source, id, edge) in sources {
        let path = directory.join(&source.path);
        let metadata = std::fs::metadata(&path).ok()?;
        if !metadata.is_file() {
            return None;
        }
        let file = File::open(&path).ok()?;
        let bytes = metadata.len();
        let mut reader = BufReader::new(file);
        let mut line = Vec::new();
        let header_bytes = read_line(&mut reader, &mut line, &path).ok()?;
        let columns = fields(&line, manifest.delimiter as u8).count();
        let mut sample = Vec::new();
        let mut sample_bytes = 0;
        while sample.len() < 64 && sample_bytes < 128 * 1024 {
            let mut line = Vec::new();
            let len = read_line(&mut reader, &mut line, &path).ok()?;
            if len == 0 {
                break;
            }
            sample_bytes += len;
            sample.push(line);
        }
        if sample.is_empty() {
            continue;
        }
        let mut endpoints = ah_hash_map();
        let kind = if let Some(edge) = edge {
            // Endpoint values have fixed-width keys. Their real IDs are
            // assigned when the node sources are loaded.
            for row in &sample {
                let values = fields(row, manifest.delimiter as u8).collect::<SmallVec<[_; 16]>>();
                for link in [&edge.from, &edge.to] {
                    endpoints.insert(values.get(link.column)?.to_vec(), 1);
                }
            }
            InputKind::Edge {
                from: (&edge.from, &endpoints),
                to: (&edge.to, &endpoints),
                undirected: edge.undirected,
            }
        } else {
            InputKind::Node(id)
        };
        let plan = SourcePlan::new(source, kind, &manifest.indexes, columns, dictionary).ok()?;
        let mut rows = Vec::new();
        let mut ids = Vec::new();
        for (offset, line) in sample.iter().enumerate() {
            let values = fields(line, manifest.delimiter as u8).collect::<SmallVec<[_; 16]>>();
            plan.decode(
                1 + offset as u64 * plan.stride,
                &values,
                &mut rows,
                &mut ids,
            )
            .ok()?;
        }
        let payload_bytes = u128::from(bytes.saturating_sub(header_bytes as u64));
        for (size, keys) in sizes.iter_mut().zip(
            index_keys(
                table,
                indexes,
                &rows,
                plan.roles,
                plan.edge_codes.as_deref(),
            )
            .ok()?,
        ) {
            let sample_cost = keys.estimated_sort_bytes() as u128;
            let estimate = sample_cost * payload_bytes / sample_bytes as u128;
            *size = size.saturating_add(usize::try_from(estimate).unwrap_or(usize::MAX));
        }
    }
    Some(sizes)
}

struct InputReader {
    reader: BufReader<File>,
    line: usize,
    batch: usize,
    next_id: u64,
}

struct RawBatch {
    index: usize,
    line: usize,
    first_id: u64,
    rows: Vec<Vec<u8>>,
}

impl InputReader {
    fn batch(&mut self, path: &Path, stride: u64) -> Result<Option<RawBatch>, QueryError> {
        let mut rows = Vec::with_capacity(BATCH_ROWS);
        let mut bytes = 0;
        while rows.len() < BATCH_ROWS && bytes < BATCH_BYTES {
            let mut line = Vec::new();
            let len = read_line(&mut self.reader, &mut line, path)?;
            if len == 0 {
                break;
            }
            bytes += len;
            rows.push(line);
        }
        if rows.is_empty() {
            return Ok(None);
        }
        let batch = RawBatch {
            index: self.batch,
            line: self.line,
            first_id: self.next_id,
            rows,
        };
        self.next_id = (batch.rows.len() as u64)
            .checked_mul(stride)
            .and_then(|span| self.next_id.checked_add(span))
            .ok_or_else(|| invalid("Graph import element ID range exhausted"))?;
        self.line += batch.rows.len();
        self.batch += 1;
        Ok(Some(batch))
    }
}

struct PreparedBatch {
    index: usize,
    rows: usize,
    ids: Vec<(Vec<u8>, u64)>,
    keys: Vec<LoadDataIndexKeyBatch>,
    locations: Vec<RowId>,
}

struct Loader<'a> {
    table: &'a TableSchema,
    txn_id: u64,
    indexes: Vec<ImportIndex>,
    index_keys: Vec<u64>,
    builder: ShadowGenerationBuilder,
    appender: ShadowHeapAppender,
    directory: &'a Path,
    dictionary: &'a LabelIds,
    delimiter: u8,
    workers: usize,
    batch: usize,
    next_id: u64,
    ids_charge: ControlledMemoryCharge,
}

fn count_index_keys(counts: &mut [u64], keys: &[LoadDataIndexKeyBatch]) {
    for (count, batch) in counts.iter_mut().zip(keys) {
        *count += batch.key_count() as u64;
    }
}

impl Loader<'_> {
    fn source(
        &mut self,
        source: &Source,
        kind: InputKind<'_>,
        indexes: &[NamedIndex],
        mut ids: Option<&mut NodeIds>,
    ) -> Result<u64, QueryError> {
        let path = self.directory.join(&source.path);
        let mut reader = BufReader::with_capacity(
            256 * 1024,
            File::open(&path).map_err(|err| io_error(&path, err))?,
        );
        let mut header = Vec::new();
        if read_line(&mut reader, &mut header, &path)? == 0 {
            return Err(invalid(format!("{} has no header", path.display())));
        }
        let plan = SourcePlan::new(
            source,
            kind,
            indexes,
            fields(&header, self.delimiter).count(),
            self.dictionary,
        )?;
        let input = Mutex::new(InputReader {
            reader,
            line: 2,
            batch: self.batch,
            next_id: self.next_id,
        });
        let (tx, rx) = mpsc::sync_channel(self.workers);
        let mut count = 0;
        let mut expected = self.batch;
        let table = self.table;
        let txn_id = self.txn_id;
        let index_programs = &self.indexes;
        let appender = &self.appender;
        let delimiter = self.delimiter;
        let builder = &mut self.builder;
        let ids_charge = &mut self.ids_charge;
        let index_keys = &mut self.index_keys;
        std::thread::scope(|scope| -> Result<(), QueryError> {
            for _ in 0..self.workers {
                let tx = tx.clone();
                let input = &input;
                let path = &path;
                let plan = &plan;
                scope.spawn(move || {
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        loop {
                            let batch = input
                                .lock()
                                .map_err(|_| invalid("Graph import reader stopped"))?
                                .batch(path, plan.stride)?;
                            let Some(batch) = batch else { break };
                            let prepared = prepare_batch(
                                table,
                                txn_id,
                                index_programs,
                                appender,
                                delimiter,
                                path,
                                plan,
                                batch,
                            )?;
                            let (consumed, ready) = mpsc::sync_channel(0);
                            if tx.send(Ok((prepared, consumed))).is_err() || ready.recv().is_err() {
                                break;
                            }
                        }
                        Ok(())
                    }))
                    .unwrap_or_else(|_| Err(invalid("Graph import worker panicked")));
                    if let Err(error) = result {
                        let _ = tx.send(Err(error));
                        appender.cancel();
                    }
                });
            }
            drop(tx);
            let result = (|| {
                let mut pending = std::collections::BTreeMap::new();
                for result in &rx {
                    let (prepared, consumed) = result?;
                    pending.insert(prepared.index, (prepared, consumed));
                    while let Some((batch, consumed)) = pending.remove(&expected) {
                        if let Some(ids) = &mut ids {
                            let bytes = batch
                                .ids
                                .iter()
                                .map(|(key, _)| {
                                    key.capacity() + 2 * std::mem::size_of::<(Vec<u8>, u64)>()
                                })
                                .sum();
                            ids_charge.try_grow(bytes)?;
                            for (key, id) in batch.ids {
                                if ids.insert(key, id).is_some() {
                                    return Err(invalid(format!(
                                        "{}: duplicate graph import node ID",
                                        path.display()
                                    )));
                                }
                            }
                        }
                        count_index_keys(index_keys, &batch.keys);
                        builder.feed_prepared_batch(batch.keys, &batch.locations)?;
                        count += batch.rows as u64;
                        expected += 1;
                        let _ = consumed.send(());
                    }
                }
                Ok(())
            })();
            if result.is_err() {
                appender.cancel();
                drop(rx);
            }
            result
        })?;
        let input = input
            .into_inner()
            .map_err(|_| invalid("Graph import reader stopped"))?;
        debug_assert_eq!(expected, input.batch);
        self.batch = input.batch;
        self.next_id = input.next_id;
        Ok(count)
    }
}

fn prepare_batch(
    table: &TableSchema,
    txn_id: u64,
    index_programs: &[ImportIndex],
    appender: &ShadowHeapAppender,
    delimiter: u8,
    path: &Path,
    plan: &SourcePlan<'_>,
    batch: RawBatch,
) -> Result<PreparedBatch, QueryError> {
    let mut rows = Vec::with_capacity(batch.rows.len() * plan.stride as usize);
    let mut ids = Vec::new();
    let mut columns = Vec::with_capacity(plan.field_count);
    for (offset, raw) in batch.rows.iter().enumerate() {
        columns.clear();
        columns.extend(fields(raw, delimiter));
        let id = batch.first_id + offset as u64 * plan.stride;
        plan.decode(id, &columns, &mut rows, &mut ids)
            .map_err(|err| {
                let message = format!(
                    "{}:{}: {}",
                    path.display(),
                    batch.line + offset,
                    err.message()
                );
                err.with_message(message)
            })?;
    }
    let keys = index_keys(
        table,
        index_programs,
        &rows,
        plan.roles,
        plan.edge_codes.as_deref(),
    )?;
    let payloads = rows
        .iter()
        .map(|values| crate::storage::encode_visible_row_payload(values, &table.row_codec, txn_id))
        .collect::<Result<Vec<_>, _>>()?;
    let locations = appender.append_batch(batch.index, payloads)?;
    Ok(PreparedBatch {
        index: batch.index,
        rows: batch.rows.len(),
        ids,
        keys,
        locations,
    })
}

pub(in crate::engine::executor) fn import(
    db: &Arc<Database>,
    path: &Path,
    workers: usize,
) -> Result<GraphImportStatistics, QueryError> {
    let source = File::open(path).map_err(|err| io_error(path, err))?;
    let manifest: Manifest = serde_json::from_reader(BufReader::new(source))
        .map_err(|err| invalid(format!("{}: {err}", path.display())))?;
    if !(1..=64).contains(&workers) {
        return Err(invalid("Graph import workers must be between 1 and 64"));
    }
    if !manifest.delimiter.is_ascii_graphic() {
        return Err(invalid(
            "Graph import delimiter must be a printable ASCII character",
        ));
    }
    if manifest.graph.is_empty()
        || manifest.graph.len() > 51
        || !manifest
            .graph
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        return Err(invalid(
            "Graph names must be ASCII identifiers of at most 51 bytes",
        ));
    }
    db.create_database_with_options(&manifest.database, true, None, None)?;
    let name = table_key(
        &manifest.database,
        &super::super::internal_name(&manifest.graph),
    );
    if db.relation_name_exists(&name) {
        return Err(invalid("Graph import requires a new graph name"));
    }
    create_with_ranges(db, &name, &manifest.edge_ranges)?;
    let table = db.graph_descriptor(&name)?;
    let txn = db.begin_txn()?;
    let result = import_new_graph(db, &table, txn, &manifest, path, workers);
    if result.is_err() {
        let _ = db.rollback_txn(txn.txn_id);
        let _no_recycle = crate::recyclebin::PolicyGuard::enter(Some(false));
        if let Err(error) = db.drop_tables(&[name], false) {
            crate::util::logging::log_message(format_args!("Graph import cleanup failed: {error}"));
        }
    }
    result
}

fn import_new_graph(
    db: &Arc<Database>,
    table: &Arc<TableSchema>,
    txn: TxnView,
    manifest: &Manifest,
    path: &Path,
    workers: usize,
) -> Result<GraphImportStatistics, QueryError> {
    let started = Instant::now();
    db.check_dml_allowed(txn)?;
    let mut dictionary = LabelIds::new();
    for edge in &manifest.edges {
        for label in &edge.source.labels {
            dictionary.insert(token(label)?, 0);
        }
        if let Some(column) = &edge.source.label_column {
            for label in column.values.values() {
                dictionary.insert(token(label)?, 0);
            }
        }
    }
    for (offset, code) in dictionary.values_mut().enumerate() {
        *code = (manifest.indexes.len() + offset + 1) as u64;
    }
    let indexes = prepare_indexes(table)?;
    let directory = path.parent().unwrap_or(Path::new("."));
    let estimates = estimate_index_sizes(directory, manifest, table, &indexes, &dictionary);
    let mut builder = db
        .try_begin_shadow_generation(txn.txn_id, table.clone(), estimates.as_deref())?
        .ok_or_else(|| invalid("Graph import target is not empty"))?;
    builder.require_unique_keys(NODE_UNIQUE)?;
    builder.start_parallel_index_feed(workers)?;
    let mut loader = Loader {
        table,
        txn_id: txn.txn_id,
        indexes,
        index_keys: vec![0; table.indexes.len()],
        appender: builder.heap_appender(),
        builder,
        directory,
        dictionary: &dictionary,
        delimiter: manifest.delimiter as u8,
        workers,
        batch: 0,
        next_id: 1,
        ids_charge: ControlledMemoryCharge::try_new(ControlledMemoryCategory::StorageScratch, 0)?,
    };
    if !manifest.indexes.is_empty() || !dictionary.is_empty() {
        let mut names = ah_hash_set();
        let mut rows = Vec::with_capacity(manifest.indexes.len());
        for index in &manifest.indexes {
            if index.name.is_empty() || !names.insert(&index.name) {
                return Err(invalid(
                    "Graph import index names must be nonempty and unique",
                ));
            }
            token(&index.spec.label)?;
            let descriptor = serde_json::to_value(&index.spec)
                .map_err(|_| invalid("Invalid graph index definition"))?;
            rows.push([
                Value::UInt(loader.next_id),
                Value::UInt(INDEX),
                Value::UInt(0),
                Value::UInt(0),
                Value::Bytes(token(&index.name)?),
                json(descriptor),
                Value::Null,
                Value::Null,
                Value::Null,
            ]);
            loader.next_id += 1;
        }
        for (label, &code) in &dictionary {
            rows.push([
                Value::UInt(code),
                Value::UInt(EDGE_LABEL),
                Value::UInt(0),
                Value::UInt(0),
                Value::Bytes(label.clone()),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ]);
            loader.next_id += 1;
        }
        let keys = index_keys(
            table,
            &loader.indexes,
            &rows,
            (1 << INDEX) | (1 << EDGE_LABEL),
            None,
        )?;
        let payloads = rows
            .iter()
            .map(|values| {
                crate::storage::encode_visible_row_payload(values, &table.row_codec, txn.txn_id)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let locations = loader.appender.append_batch(0, payloads)?;
        count_index_keys(&mut loader.index_keys, &keys);
        loader.builder.feed_prepared_batch(keys, &locations)?;
        loader.batch += 1;
    }
    let mut ids = ah_hash_map::<&str, NodeIds>();
    let mut statistics = GraphImportStatistics::default();
    for input in &manifest.nodes {
        let namespace = ids
            .entry(input.id.namespace.as_str())
            .or_insert_with(ah_hash_map);
        let count = loader.source(
            &input.source,
            InputKind::Node(&input.id),
            &manifest.indexes,
            Some(namespace),
        )?;
        statistics.nodes += count;
        statistics.inputs.push(GraphImportInput {
            path: input.source.path.clone(),
            rows: count,
        });
    }
    for input in &manifest.edges {
        let namespace = |endpoint: &Endpoint| {
            ids.get(endpoint.namespace.as_str()).ok_or_else(|| {
                invalid(format!(
                    "Unknown graph import node namespace '{}'",
                    endpoint.namespace,
                ))
            })
        };
        let kind = InputKind::Edge {
            from: (&input.from, namespace(&input.from)?),
            to: (&input.to, namespace(&input.to)?),
            undirected: input.undirected,
        };
        let count = loader.source(&input.source, kind, &[], None)?;
        statistics.edges += count;
        statistics.inputs.push(GraphImportInput {
            path: input.source.path.clone(),
            rows: count,
        });
    }
    drop(ids);
    loader.ids_charge.shrink(loader.ids_charge.bytes());
    statistics.write_seconds = started.elapsed().as_secs_f64();
    let started = Instant::now();
    db.advance_load_auto_increment_explicit_max(table, loader.next_id - 1)?;
    let mut published = loader.builder.finish_and_publish()?;
    if let Err(error) = db.commit_txn(txn.txn_id) {
        published.rollback_uncommitted();
        return Err(error);
    }
    if let Err(error) = published.mark_committed() {
        crate::util::logging::log_message(format_args!(
            "Graph import committed-marker write failed: {error}"
        ));
    }
    if let Err(error) = published.finalize_committed() {
        crate::util::logging::log_message(format_args!(
            "Graph import post-commit cleanup failed: {error}"
        ));
    }
    statistics.publish_seconds = started.elapsed().as_secs_f64();
    statistics.heap_bytes =
        db.heap_page_count_for_storage(table.id).unwrap_or(0) * crate::storage::PAGE_SIZE as u64;
    statistics.indexes = table
        .indexes
        .iter()
        .zip(loader.index_keys)
        .enumerate()
        .map(|(position, (index, keys))| GraphImportIndex {
            name: index.name.clone(),
            keys,
            estimated_sort_bytes: estimates.as_ref().map(|sizes| sizes[position]),
            bytes: db.index_storage_bytes(table, table.id, index).unwrap_or(0),
        })
        .collect();
    Ok(statistics)
}

#[cfg(test)]
mod tests;
