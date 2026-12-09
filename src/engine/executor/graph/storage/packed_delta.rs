// Mutable per-element overlays keep immutable column blocks useful after DML.

const PROJECTION_DELTA_INDEX: &str = "g_projection_delta";

impl GraphStore<'_> {
    pub(super) fn backfill_projection_range(
        &self,
        owner: u64,
        spec: &ReadProjection,
        source: &GraphStore<'_>,
        members: Option<&property::LabelMembers>,
        first: u64,
        last: u64,
    ) -> Result<u64, QueryError> {
        let mut windows = ah_hash_map::<u64, Vec<(u16, u64, Vec<Json>)>>();
        let mut scratch = super::super::super::mem_budget::ScopedCharge::for_budget(
            super::super::super::mem_budget::current_budget(),
        );
        let mut count = 0;
        let edge_code = if spec.node {
            None
        } else {
            source.edge_label_code(&spec.label)?
        };
        let mut source_rows = Vec::new();
        self.db.scan_rows_columns_storage_streaming_range_with_ids(
            &self.table,
            self.table.id,
            source.txn,
            &[ID, ROLE, PAYLOAD, LABELS],
            first,
            last,
            |rid, values| {
                let role = uint(&values[1])?;
                if role <= UNDIRECTED && (role == NODE) == spec.node {
                    scratch.add(
                        super::super::super::mem_budget::estimate_row_bytes(values)
                            .saturating_mul(2),
                    )?;
                    source_rows.push((rid, values.to_vec()));
                }
                Ok(())
            },
        )?;
        // Membership probes can read another heap root and must happen after
        // releasing the scan's heap latch, including when writers are queued.
        for (rid, values) in source_rows {
            crate::engine::cancel::check_cancelled()?;
            let role = uint(&values[1])?;
            let element = ElementRef {
                id: uint(&values[0])?,
                role,
                row: rid,
            };
            let member = if spec.node {
                members.is_some_and(|members| members.contains(element.id))
            } else if let Some(code) = edge_code {
                let mut member = false;
                for label in edge_label_codes(&values[3])? {
                    if label? == code {
                        member = true;
                        break;
                    }
                }
                member
            } else {
                false
            };
            if !member {
                continue;
            }
            let properties = spec
                .fields
                .iter()
                .map(|f| read_property(&values[2], f))
                .collect::<Result<Vec<_>, _>>()?;
            scratch.add(128 + properties.iter().map(projected_value_bytes).sum::<usize>())?;
            let location = (u64::from(rid.page_id) << 18) | (u64::from(rid.slot_id) << 2) | role;
            windows.entry(element.id / WIDTH).or_default().push((
                (element.id % WIDTH) as u16,
                location,
                properties,
            ));
            count += 1;
        }
        let mut fragments = Vec::new();
        for (block, mut records) in windows {
            crate::engine::cancel::check_cancelled()?;
            records.sort_unstable_by_key(|record| record.0);
            let mut offsets = Vec::with_capacity(records.len());
            let mut locations = Vec::with_capacity(records.len());
            let mut values = vec![Vec::new(); spec.fields.len()];
            for (offset, location, properties) in records {
                offsets.push(offset);
                locations.push(location);
                for (column, property) in values.iter_mut().zip(properties) {
                    column.push(property);
                }
            }
            let columns = values
                .into_iter()
                .map(|values| {
                    if values.iter().all(|value| value.as_i64().is_some()) {
                        PackedColumn::Integers(
                            values.into_iter().map(|v| v.as_i64().unwrap()).collect(),
                        )
                    } else {
                        PackedColumn::Scalars(values)
                    }
                })
                .collect();
            fragments.push(vec![
                Value::Null,
                Value::UInt(FRAGMENT),
                Value::UInt(block),
                Value::UInt(owner),
                Value::Null,
                encode(Fragment {
                    offsets,
                    locations,
                    columns,
                })?,
            ]);
        }
        self.insert_derived_rows(fragments)?;
        Ok(count)
    }

    fn projection_member(
        &self,
        element: ElementRef,
        spec: &ReadProjection,
    ) -> Result<bool, QueryError> {
        if element.node() != spec.node {
            return Ok(false);
        }
        if spec.node {
            return Ok(self
                .node_labels(element, self.txn)?
                .iter()
                .any(|(_, label)| label == &spec.label));
        }
        let Some(code) = self.edge_label_code(&spec.label)? else {
            return Ok(false);
        };
        let Some(row) = self.read_at(element.row, self.txn)? else {
            return Ok(false);
        };
        for value in edge_label_codes(&row.values[LABELS])? {
            if value? == code {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn base_contains(&self, owner: u64, id: u64) -> Result<bool, QueryError> {
        let key = IndexKey(smallvec![KeyPart::UInt(owner), KeyPart::UInt(id / WIDTH)]);
        for rid in self.prefix(PROJECTION_BLOCK, key, self.current())? {
            if let Some(row) = self.read_at(rid, self.current())? {
                let Value::Json(bytes) = &row.values[PAYLOAD] else {
                    return Err(invalid("Missing graph projection data"));
                };
                let value = crate::engine::json::JsonbRef::new(bytes)?;
                let offsets = value
                    .get("offsets")
                    .ok_or_else(|| invalid("Invalid graph projection offsets"))?;
                if offsets
                    .array_iter()
                    .any(|offset| offset.as_u64() == Some(id % WIDTH))
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    pub(super) fn sync_projection_owner(
        &self,
        owner: u64,
        spec: &ReadProjection,
        element: ElementRef,
        source: Option<&GraphStore<'_>>,
    ) -> Result<(), QueryError> {
        let mut fragment = None;
        if let Some(source) = source {
            if source.projection_member(element, spec)? {
                let Some(values) = source.db.read_row_columns_at(
                    source.table.id,
                    &source.table,
                    element.row,
                    source.txn,
                    &[PAYLOAD],
                )?
                else {
                    return Err(invalid("Missing projected graph element"));
                };
                let columns = spec
                    .fields
                    .iter()
                    .map(|field| {
                        read_property(&values[0], field)
                            .map(|value| PackedColumn::Scalars(vec![value]))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                fragment = Some(Fragment {
                    offsets: vec![(element.id % WIDTH) as u16],
                    locations: vec![
                        (u64::from(element.row.page_id) << 18)
                            | (u64::from(element.row.slot_id) << 2)
                            | element.role,
                    ],
                    columns,
                });
            }
        }
        let view = self.current();
        let key = IndexKey(smallvec![KeyPart::UInt(owner), KeyPart::UInt(element.id)]);
        let mut existing = None;
        for rid in self.prefix(PROJECTION_DELTA_INDEX, key, view)? {
            if self.read_at(rid, view)?.is_some() {
                existing = Some(rid);
                break;
            }
        }
        if fragment.is_none() && !self.base_contains(owner, element.id)? {
            if let Some(rid) = existing {
                self.delete_row(rid)?;
            }
            return Ok(());
        }
        let value = encode(fragment)?;
        if let Some(rid) = existing {
            if self
                .read_at(rid, view)?
                .is_some_and(|row| row.values[PAYLOAD] == value)
            {
                return Ok(());
            }
            self.db
                .update_row_by_id(self.txn, &self.table, rid, |values| {
                    let mut updated = values.to_vec();
                    updated[PAYLOAD] = value.clone();
                    Ok(updated)
                })?;
        } else {
            self.insert_row(vec![
                Value::Null,
                Value::UInt(PROJECTION_DELTA),
                Value::UInt(element.id),
                Value::UInt(owner),
                Value::Null,
                value,
            ])?;
        }
        Ok(())
    }

    pub(super) fn sync_public_projections(
        &mut self,
        element: ElementRef,
        deleted: bool,
    ) -> Result<(), QueryError> {
        self.sync_public_projections_for(element, deleted, None)
    }

    pub(super) fn sync_changed_projections(
        &mut self,
        element: ElementRef,
        field: &str,
        label: bool,
    ) -> Result<(), QueryError> {
        self.sync_public_projections_for(element, false, Some((field, label)))
    }

    fn sync_public_projections_for(
        &mut self,
        element: ElementRef,
        deleted: bool,
        change: Option<(&str, bool)>,
    ) -> Result<(), QueryError> {
        let source = GraphStore::new_internal(self.db, self.table.clone(), self.current())?;
        for rid in source.prefix(
            "g_out",
            IndexKey(smallvec![KeyPart::UInt(DEFINITION)]),
            source.txn,
        )? {
            if let Some(row) = source.read_at(rid, source.txn)? {
                let descriptor: Descriptor = decode(&row.values[PAYLOAD])?;
                if descriptor.version != crate::storage::format_versions::GRAPH_STORAGE_VERSION {
                    return Err(invalid("Unsupported graph projection format"));
                }
                if descriptor.state != ObjectState::Public
                    || descriptor.generation != self.table.active_generation
                    || descriptor.spec.node != element.node()
                    || change.is_some_and(|(field, label)| {
                        if label {
                            descriptor.spec.label != field
                        } else {
                            !descriptor.spec.fields.iter().any(|value| value == field)
                        }
                    })
                {
                    continue;
                }
                self.sync_projection_owner(
                    uint(&row.values[ID])?,
                    &descriptor.spec,
                    element,
                    (!deleted).then_some(&source),
                )?;
            }
        }
        self.packed = StatementProjection::default();
        self.projected_values.remove(&element.row);
        self.projection_payloads.remove(&element.row);
        Ok(())
    }

    fn projection_deltas(
        &mut self,
        owner: u64,
        ids: &[u64],
        fields: usize,
    ) -> Result<Option<AhHashMap<u64, Option<Arc<Fragment>>>>, QueryError> {
        if !self.reserve_projection(ids.len().saturating_mul(96)) {
            return Ok(None);
        }
        let mut unique = ids.to_vec();
        unique.sort_unstable();
        unique.dedup();
        let mut deltas = ah_hash_map();
        for id in unique {
            if deltas.contains_key(&id) {
                continue;
            }
            let key = IndexKey(smallvec![KeyPart::UInt(owner), KeyPart::UInt(id)]);
            for rid in self.prefix(PROJECTION_DELTA_INDEX, key, self.txn)? {
                if let Some(row) = self.read_at(rid, self.txn)? {
                    if let Value::Json(bytes) = &row.values[PAYLOAD] {
                        if !self
                            .reserve_projection(bytes.len().saturating_mul(8).saturating_add(128))
                        {
                            return Ok(None);
                        }
                    }
                    let fragment: Option<Fragment> = decode(&row.values[PAYLOAD])?;
                    if let Some(fragment) = &fragment {
                        if fragment.offsets.as_slice() != [(id % WIDTH) as u16]
                            || fragment.locations.len() != 1
                            || fragment.columns.len() != fields
                            || fragment.columns.iter().any(|column| match column {
                                PackedColumn::Integers(v) => v.len() != 1,
                                PackedColumn::Scalars(v) => v.len() != 1,
                            })
                        {
                            return Err(invalid("Invalid graph projection delta"));
                        }
                    }
                    deltas.insert(id, fragment.map(Arc::new));
                }
            }
        }
        Ok(Some(deltas))
    }
}
