use bson::{Bson, Document};
use std::marker::PhantomData;

use super::cursor::{FindCursor, FindCursorState, OwnedFindIter};
use super::{
    build_seek_prefix, deserialize_document, ensure_id, extract_equality_fields, extract_id_string,
    serialize_document, Collection, CollectionError, CollectionResult, DeleteOptions, DeleteResult,
    FindOptions, InsertManyResult, InsertOneResult, InsertOptions, UpdateOptions, UpdateResult,
};
use crate::planner::{plan_query, ExecutionPlan};
use crate::query::eval_query;
use crate::storage::{StorageCursor, StorageSession};
use crate::update::apply_update;

fn project_value(value: &Bson, fields: &Document, inclusion: bool) -> Bson {
    match value {
        Bson::Array(items) => Bson::Array(
            items
                .iter()
                .map(|item| project_value(item, fields, inclusion))
                .collect(),
        ),
        Bson::Document(source) => {
            let mut result = if inclusion {
                Document::new()
            } else {
                source.clone()
            };
            for (field, selection) in fields {
                if let Some(subfields) = selection.as_document() {
                    if let Some(value) = source.get(field) {
                        if matches!(value, Bson::Document(_) | Bson::Array(_)) {
                            result.insert(field, project_value(value, subfields, inclusion));
                        }
                    }
                } else if inclusion {
                    if let Some(value) = source.get(field) {
                        result.insert(field, value.clone());
                    }
                } else {
                    result.remove(field);
                }
            }
            Bson::Document(result)
        }
        _ => value.clone(),
    }
}

pub fn project_find(docs: Vec<Document>, projection: &Document) -> CollectionResult<Vec<Document>> {
    if projection.is_empty() {
        return Ok(docs);
    }
    let mut inclusion = false;
    let mut exclusion = false;
    let mut id_excluded = false;
    let mut fields = Document::new();
    for (field, value) in projection {
        let included = match value {
            Bson::Boolean(v) => *v,
            Bson::Int32(v) => *v != 0,
            Bson::Int64(v) => *v != 0,
            _ => {
                return Err(CollectionError::Other(
                    "unsupported find projection expression".into(),
                ))
            }
        };
        if field == "_id" {
            id_excluded = !included;
            continue;
        }
        inclusion |= included;
        exclusion |= !included;
        let parts: Vec<_> = field.split('.').collect();
        let mut current = &mut fields;
        for part in &parts[..parts.len() - 1] {
            if !current.contains_key(*part) {
                current.insert(*part, Document::new());
            }
            current = current
                .get_document_mut(*part)
                .map_err(|_| CollectionError::Other("conflicting projection paths".into()))?;
        }
        if current.contains_key(parts[parts.len() - 1]) {
            return Err(CollectionError::Other(
                "conflicting projection paths".into(),
            ));
        }
        current.insert(parts[parts.len() - 1], true);
    }
    if inclusion && exclusion {
        return Err(CollectionError::Other(
            "cannot mix inclusion and exclusion in a find projection".into(),
        ));
    }
    if !inclusion && !exclusion {
        inclusion = !id_excluded;
    }
    Ok(docs
        .into_iter()
        .map(|doc| {
            let Bson::Document(mut projected) =
                project_value(&Bson::Document(doc.clone()), &fields, inclusion)
            else {
                unreachable!()
            };
            if inclusion && !id_excluded {
                if let Some(id) = doc.get("_id") {
                    projected.insert("_id", id.clone());
                }
            } else if id_excluded {
                projected.remove("_id");
            }
            projected
        })
        .collect())
}

pub(super) fn build_upsert_document(
    filter: &Document,
    update: &Document,
) -> CollectionResult<Document> {
    let mut doc = extract_equality_fields(filter);
    let original_id = doc.get("_id").cloned();
    crate::update::apply_update_for_upsert(&mut doc, update)
        .map_err(CollectionError::UpdateError)?;
    if original_id.is_some() && doc.get("_id") != original_id.as_ref() {
        return Err(CollectionError::UpdateError(
            "cannot modify immutable field _id".into(),
        ));
    }
    ensure_id(&mut doc);
    Ok(doc)
}

impl<S: StorageSession> Collection<S> {
    /// Insert a single document into the collection
    ///
    /// If the document does not have an `_id` field, one will be generated.
    ///
    /// # Arguments
    ///
    /// * `document` - The document to insert
    ///
    /// # Returns
    ///
    /// `InsertOneResult` containing the inserted document's `_id`
    pub fn insert_one(&self, document: Document) -> CollectionResult<InsertOneResult> {
        self.insert_one_with_options(document, InsertOptions::default())
    }

    pub fn insert_one_with_options(
        &self,
        document: Document,
        opts: InsertOptions,
    ) -> CollectionResult<InsertOneResult> {
        self.with_batched_write(|col| col.insert_one_inner(document, opts.internal))
    }

    pub(super) fn insert_one_inner(
        &self,
        mut document: Document,
        internal: bool,
    ) -> CollectionResult<InsertOneResult> {
        let inserted_id = ensure_id(&mut document);

        self.validate_doc(&document)?;

        let key_str = extract_id_string(&document)?;
        if self.fetch_doc_by_id_str(&key_str)?.is_some() {
            return Err(CollectionError::UniqueConstraintViolation(format!(
                "duplicate _id: {inserted_id}"
            )));
        }
        self.insert_into_indexes(&document)?;

        let doc_bytes = serialize_document(&document)?;

        let mut cursor = self.cursor()?;
        cursor.set_key_str(&key_str);
        cursor.set_value_raw(&doc_bytes);
        cursor.insert()?;

        self.append_oplog_if_enabled(
            "insert",
            inserted_id.clone(),
            Some(document),
            internal,
            None,
        )?;

        Ok(InsertOneResult { inserted_id })
    }

    /// Insert multiple documents into the collection
    ///
    /// If any document does not have an `_id` field, one will be generated.
    ///
    /// # Arguments
    ///
    /// * `documents` - The documents to insert
    ///
    /// # Returns
    ///
    /// `InsertManyResult` containing the inserted documents' `_id`s
    pub fn insert_many(&self, documents: Vec<Document>) -> CollectionResult<InsertManyResult> {
        self.insert_many_with_options(documents, InsertOptions::default())
    }

    pub fn insert_many_with_options(
        &self,
        mut documents: Vec<Document>,
        opts: InsertOptions,
    ) -> CollectionResult<InsertManyResult> {
        let mut inserted_ids = Vec::with_capacity(documents.len());

        for doc in &mut documents {
            let id = ensure_id(doc);
            self.validate_doc(doc)?;
            inserted_ids.push(id);
        }

        self.with_batched_write(|col| {
            for doc in &documents {
                col.insert_one_inner(doc.clone(), opts.internal)?;
            }
            Ok(InsertManyResult {
                inserted_ids: inserted_ids.clone(),
            })
        })
    }

    /// Find the first document matching the filter
    ///
    /// # Arguments
    ///
    /// * `filter` - Query filter (empty document matches all)
    ///
    /// # Returns
    ///
    /// The first matching document, or `None` if no match found
    pub fn find_one(&self, filter: Document) -> CollectionResult<Option<Document>> {
        let indexes = self.list_indexes()?;
        let plan = plan_query(&filter, &indexes);

        match &plan.execution_plan {
            ExecutionPlan::IndexSeek {
                index_name,
                index_keys,
                seek_values,
            } => self.find_one_with_index_seek(&filter, index_name, index_keys, seek_values),
            ExecutionPlan::IndexScan {
                index_name,
                index_keys,
            } => self.find_one_with_index_scan(&filter, index_name, index_keys),
            ExecutionPlan::CollectionScan => self.find_one_with_collection_scan(&filter),
            _ => Ok(self
                .execute_plan(&plan.execution_plan, &filter)?
                .into_iter()
                .next()),
        }
    }

    /// Return a streaming iterator over all documents matching the filter.
    ///
    /// Unlike [`find`], this does **not** materialize the full result set.
    /// Documents are deserialized and filtered lazily as the iterator is
    /// advanced, using the query planner to choose the best access strategy
    /// (collection scan, index scan, or index seek).
    pub fn find_iter(&self, filter: Document) -> CollectionResult<FindCursor<'_, S::Cursor>> {
        let indexes = self.list_indexes()?;
        let plan = plan_query(&filter, &indexes);

        let state = match &plan.execution_plan {
            ExecutionPlan::IndexSeek {
                index_name,
                index_keys,
                seek_values,
            } => {
                let index_table = format!("{}.idx_{}", self.collection_name, index_name);
                let index_cursor = self.session.open_cursor(&index_table)?;
                let data_cursor = self.cursor()?;
                let seek_key = build_seek_prefix(index_keys, seek_values);
                FindCursorState::IndexSeek {
                    index_cursor,
                    data_cursor,
                    seek_key,
                    positioned: false,
                }
            }
            ExecutionPlan::IndexScan {
                index_name,
                index_keys: _,
            } => {
                let index_table = format!("{}.idx_{}", self.collection_name, index_name);
                let index_cursor = self.session.open_cursor(&index_table)?;
                let data_cursor = self.cursor()?;
                FindCursorState::IndexScan {
                    index_cursor,
                    data_cursor,
                }
            }
            ExecutionPlan::CollectionScan => {
                let cursor = self.cursor()?;
                FindCursorState::CollectionScan { cursor }
            }
            _ => {
                let docs = self.execute_plan(&plan.execution_plan, &filter)?;
                FindCursorState::Materialized { docs, next_ix: 0 }
            }
        };

        Ok(FindCursor {
            state,
            filter,
            _lifetime: PhantomData,
        })
    }

    /// Find all documents matching the query filter
    ///
    /// # Arguments
    ///
    /// * `filter` - Query filter (empty document matches all)
    ///
    /// # Returns
    ///
    /// Vector of all matching documents
    pub fn find(&self, filter: Document) -> CollectionResult<Vec<Document>> {
        self.find_iter(filter)?.collect()
    }

    /// Consume this collection and return a lazy, owned iterator over matches.
    ///
    /// This is the primary entry point for FFI consumers (PyO3, napi) that
    /// need a `'static` iterator without materializing the full result set.
    /// The returned [`OwnedFindIter`] keeps the `Collection` (and its
    /// storage session) alive for the duration of iteration.
    ///
    /// No `unsafe` code is used -- `OwnedFindIter` holds the cursor state
    /// and the `Collection` side-by-side as plain owned fields.
    pub fn find_into_iter(self, filter: Document) -> CollectionResult<OwnedFindIter<S>> {
        let indexes = self.list_indexes()?;
        let plan = plan_query(&filter, &indexes);

        let state = match &plan.execution_plan {
            ExecutionPlan::IndexSeek {
                index_name,
                index_keys,
                seek_values,
            } => {
                let index_table = format!("{}.idx_{}", self.collection_name, index_name);
                let index_cursor = self.session.open_cursor(&index_table)?;
                let data_cursor = self.cursor()?;
                let seek_key = build_seek_prefix(index_keys, seek_values);
                FindCursorState::IndexSeek {
                    index_cursor,
                    data_cursor,
                    seek_key,
                    positioned: false,
                }
            }
            ExecutionPlan::IndexScan {
                index_name,
                index_keys: _,
            } => {
                let index_table = format!("{}.idx_{}", self.collection_name, index_name);
                let index_cursor = self.session.open_cursor(&index_table)?;
                let data_cursor = self.cursor()?;
                FindCursorState::IndexScan {
                    index_cursor,
                    data_cursor,
                }
            }
            ExecutionPlan::CollectionScan => {
                let cursor = self.cursor()?;
                FindCursorState::CollectionScan { cursor }
            }
            _ => {
                let docs = self.execute_plan(&plan.execution_plan, &filter)?;
                FindCursorState::Materialized { docs, next_ix: 0 }
            }
        };

        Ok(OwnedFindIter {
            _collection: self,
            state,
            filter,
        })
    }

    /// Find all documents matching the filter, with sort/skip/limit/projection.
    ///
    /// Uses [`plan_query_full`] so that covering indexes, sorted index scans,
    /// and other combined optimizations can fire when the caller provides
    /// projection, sort, and/or limit.
    pub fn find_with_options(
        &self,
        filter: Document,
        options: FindOptions,
    ) -> CollectionResult<Vec<Document>> {
        use crate::aggregation::stages;
        use crate::planner::plan_query_full;

        let indexes = self.list_indexes()?;
        let plan = plan_query_full(
            &filter,
            &indexes,
            None,
            options.sort.as_ref(),
            options.limit,
        );

        let skip_post_sort = matches!(plan.execution_plan, ExecutionPlan::SortedIndexScan { .. });

        let mut docs = self.execute_plan(&plan.execution_plan, &filter)?;

        if !skip_post_sort {
            if let Some(ref sort_doc) = options.sort {
                docs = stages::stage_sort(docs, &Bson::Document(sort_doc.clone()))
                    .map_err(|e| CollectionError::Other(e.to_string()))?;
            }
        }

        if let Some(n) = options.skip {
            if n > 0 {
                docs = stages::stage_skip(docs, &Bson::Int64(n))
                    .map_err(|e| CollectionError::Other(e.to_string()))?;
            }
        }

        if !skip_post_sort {
            if let Some(n) = options.limit {
                if n > 0 {
                    docs = stages::stage_limit(docs, &Bson::Int64(n))
                        .map_err(|e| CollectionError::Other(e.to_string()))?;
                }
            }
        }

        if let Some(ref proj_doc) = options.projection {
            docs = project_find(docs, proj_doc)?;
        }

        Ok(docs)
    }

    /// Find one document with options (projection, sort to pick which "first").
    pub fn find_one_with_options(
        &self,
        filter: Document,
        options: FindOptions,
    ) -> CollectionResult<Option<Document>> {
        let find_opts = FindOptions {
            limit: Some(1),
            ..options
        };
        let mut docs = self.find_with_options(filter, find_opts)?;
        Ok(if docs.is_empty() {
            None
        } else {
            Some(docs.swap_remove(0))
        })
    }

    /// Update a single document matching the query filter
    ///
    /// # Arguments
    ///
    /// * `filter` - Query filter to match documents
    /// * `update` - Update operations to apply
    ///
    /// # Returns
    ///
    /// `UpdateResult` with matched and modified counts
    pub fn update_one(&self, filter: Document, update: Document) -> CollectionResult<UpdateResult> {
        self.update_one_with_options(filter, update, UpdateOptions::default())
    }

    /// Update one document with options (e.g. upsert).
    pub fn update_one_with_options(
        &self,
        filter: Document,
        update: Document,
        options: UpdateOptions,
    ) -> CollectionResult<UpdateResult> {
        self.with_batched_write(|col| col.update_one_inner(filter, update, options))
    }

    /// Atomically update or insert a document and return its requested image.
    pub fn find_one_and_update(
        &self,
        filter: Document,
        update: Document,
        options: UpdateOptions,
        return_after: bool,
        projection: Option<Document>,
    ) -> CollectionResult<Option<Document>> {
        self.find_one_and_update_with_options(
            filter,
            update,
            options,
            return_after,
            projection,
            None,
        )
        .map(|(image, _)| image)
    }

    /// Atomic find-and-update with sort and write-result metadata.
    pub fn find_one_and_update_with_options(
        &self,
        filter: Document,
        update: Document,
        options: UpdateOptions,
        return_after: bool,
        projection: Option<Document>,
        sort: Option<Document>,
    ) -> CollectionResult<(Option<Document>, UpdateResult)> {
        if let Some(ref projection) = projection {
            project_find(Vec::new(), projection)?;
        }
        self.with_batched_write(|col| {
            let before = if let Some(sort) = sort {
                col.find_one_with_options(
                    filter.clone(),
                    FindOptions { sort: Some(sort), ..Default::default() },
                )?
            } else {
                let mut cursor = col.cursor()?;
                let mut before = None;
                loop {
                    match cursor.next() {
                        Ok(()) => {}
                        Err(crate::storage::StorageError::NotFound(_)) => break,
                        Err(err) => return Err(CollectionError::from(err)),
                    }
                    let doc = deserialize_document(&cursor.get_value_raw()?)?;
                    if eval_query(&doc, &filter).map_err(CollectionError::QueryError)? {
                        before = Some(doc);
                        break;
                    }
                }
                before
            };
            let update_filter = match &before {
                Some(doc) => bson::doc! { "_id": doc.get("_id").cloned().ok_or(CollectionError::MissingIdError)? },
                None => filter,
            };
            let result = col.update_one_inner(update_filter, update, options)?;
            let image = if return_after {
                let id = before
                    .as_ref()
                    .and_then(|doc| doc.get("_id").cloned())
                    .or_else(|| result.upserted_id.clone());
                match id {
                    Some(id) => col.find_one(bson::doc! { "_id": id })?,
                    None => None,
                }
            } else {
                before
            };
            let image = match (image, projection) {
                (Some(doc), Some(projection)) => project_find(vec![doc], &projection)?.pop(),
                (image, _) => image,
            };
            Ok((image, result))
        })
    }

    /// Atomically replace or insert one document and return its requested image.
    pub fn find_one_and_replace_with_options(
        &self,
        filter: Document,
        mut replacement: Document,
        options: UpdateOptions,
        return_after: bool,
        find_options: FindOptions,
    ) -> CollectionResult<(Option<Document>, UpdateResult)> {
        if replacement.keys().any(|key| key.starts_with('$')) {
            return Err(CollectionError::UpdateError(
                "replacement cannot contain update operators".into(),
            ));
        }
        if let Some(ref projection) = find_options.projection {
            project_find(Vec::new(), projection)?;
        }
        self.with_batched_write(|col| {
            let before = col.find_one_with_options(
                filter.clone(),
                FindOptions {
                    sort: find_options.sort,
                    ..Default::default()
                },
            )?;
            let existing_id = before.as_ref().and_then(|doc| doc.get("_id").cloned());
            let filter_id = extract_equality_fields(&filter).get("_id").cloned();
            let required_id = existing_id.as_ref().or(filter_id.as_ref());
            if let Some(id) = required_id {
                if replacement
                    .get("_id")
                    .is_some_and(|replacement_id| replacement_id != id)
                {
                    return Err(CollectionError::UpdateError(
                        "cannot modify immutable field _id".into(),
                    ));
                }
                replacement.insert("_id", id.clone());
            }
            let (image, result) = if let Some(before) = before {
                let id = existing_id.ok_or(CollectionError::MissingIdError)?;
                let modified = u64::from(before != replacement);
                if modified > 0 {
                    col.delete_one_inner(
                        bson::doc! { "_id": id },
                        DeleteOptions {
                            internal: options.internal,
                        },
                    )?;
                    col.insert_one_inner(replacement.clone(), options.internal)?;
                }
                (
                    Some(if return_after { replacement } else { before }),
                    UpdateResult {
                        matched_count: 1,
                        modified_count: modified,
                        upserted_id: None,
                    },
                )
            } else if options.upsert {
                let id = ensure_id(&mut replacement);
                col.insert_one_inner(replacement.clone(), options.internal)?;
                (
                    return_after.then_some(replacement),
                    UpdateResult {
                        matched_count: 0,
                        modified_count: 0,
                        upserted_id: Some(id),
                    },
                )
            } else {
                (
                    None,
                    UpdateResult {
                        matched_count: 0,
                        modified_count: 0,
                        upserted_id: None,
                    },
                )
            };
            let image = match (image, find_options.projection) {
                (Some(doc), Some(projection)) => project_find(vec![doc], &projection)?.pop(),
                (image, _) => image,
            };
            Ok((image, result))
        })
    }

    fn update_one_inner(
        &self,
        filter: Document,
        update: Document,
        options: UpdateOptions,
    ) -> CollectionResult<UpdateResult> {
        let mut cursor = self.cursor()?;
        let mut matched_count = 0;
        let mut modified_count = 0;

        let mut found = false;
        if cursor.next().is_ok() {
            loop {
                let doc_bytes = cursor.get_value_raw()?;
                let mut doc = deserialize_document(&doc_bytes)?;

                let matches = eval_query(&doc, &filter).map_err(CollectionError::QueryError)?;

                if matches {
                    found = true;
                    matched_count += 1;

                    let original_doc = doc.clone();

                    apply_update(&mut doc, &update).map_err(CollectionError::UpdateError)?;

                    if doc.get("_id") != original_doc.get("_id") {
                        return Err(CollectionError::UpdateError(
                            "cannot modify immutable field _id".into(),
                        ));
                    }
                    if doc != original_doc {
                        modified_count += 1;
                        self.update_in_indexes(&original_doc, &doc)?;
                        let updated_bytes = serialize_document(&doc)?;
                        cursor.set_value_raw(&updated_bytes);
                        cursor.update()?;

                        let id = doc
                            .get("_id")
                            .cloned()
                            .ok_or(CollectionError::MissingIdError)?;
                        let changed = Some(Self::doc_top_level_changed(&original_doc, &doc));
                        self.append_oplog_if_enabled(
                            "update",
                            id,
                            Some(update.clone()),
                            options.internal,
                            changed,
                        )?;
                    }

                    break;
                }

                if cursor.next().is_err() {
                    break;
                }
            }
        }

        if !found && options.upsert {
            let new_doc = build_upsert_document(&filter, &update)?;
            let upserted_id = new_doc.get("_id").cloned().unwrap_or(Bson::Null);
            self.insert_one_inner(new_doc, options.internal)?;
            return Ok(UpdateResult {
                matched_count: 0,
                modified_count: 0,
                upserted_id: Some(upserted_id),
            });
        }

        Ok(UpdateResult {
            matched_count,
            modified_count,
            upserted_id: None,
        })
    }

    /// Update all documents matching the query filter
    ///
    /// # Arguments
    ///
    /// * `filter` - Query filter to match documents
    /// * `update` - Update operations to apply
    ///
    /// # Returns
    ///
    /// `UpdateResult` with matched and modified counts
    pub fn update_many(
        &self,
        filter: Document,
        update: Document,
    ) -> CollectionResult<UpdateResult> {
        self.update_many_with_options(filter, update, UpdateOptions::default())
    }

    /// Update many documents with options (e.g. upsert).
    pub fn update_many_with_options(
        &self,
        filter: Document,
        update: Document,
        options: UpdateOptions,
    ) -> CollectionResult<UpdateResult> {
        self.with_batched_write(|col| col.update_many_inner(filter, update, options))
    }

    fn update_many_inner(
        &self,
        filter: Document,
        update: Document,
        options: UpdateOptions,
    ) -> CollectionResult<UpdateResult> {
        let mut cursor = self.cursor()?;
        let mut matched_count = 0;
        let mut modified_count = 0;

        if cursor.next().is_ok() {
            loop {
                let doc_bytes = cursor.get_value_raw()?;
                let mut doc = deserialize_document(&doc_bytes)?;

                let matches = eval_query(&doc, &filter).map_err(CollectionError::QueryError)?;

                if matches {
                    matched_count += 1;

                    let original_doc = doc.clone();

                    apply_update(&mut doc, &update).map_err(CollectionError::UpdateError)?;

                    if doc.get("_id") != original_doc.get("_id") {
                        return Err(CollectionError::UpdateError(
                            "cannot modify immutable field _id".into(),
                        ));
                    }
                    if doc != original_doc {
                        modified_count += 1;
                        self.update_in_indexes(&original_doc, &doc)?;
                        let updated_bytes = serialize_document(&doc)?;
                        cursor.set_value_raw(&updated_bytes);
                        cursor.update()?;

                        let id = doc
                            .get("_id")
                            .cloned()
                            .ok_or(CollectionError::MissingIdError)?;
                        let changed = Some(Self::doc_top_level_changed(&original_doc, &doc));
                        self.append_oplog_if_enabled(
                            "update",
                            id,
                            Some(update.clone()),
                            options.internal,
                            changed,
                        )?;
                    }
                }

                if cursor.next().is_err() {
                    break;
                }
            }
        }

        if matched_count == 0 && options.upsert {
            let new_doc = build_upsert_document(&filter, &update)?;
            let upserted_id = new_doc.get("_id").cloned().unwrap_or(Bson::Null);
            self.insert_one_inner(new_doc, options.internal)?;
            return Ok(UpdateResult {
                matched_count: 0,
                modified_count: 0,
                upserted_id: Some(upserted_id),
            });
        }

        Ok(UpdateResult {
            matched_count,
            modified_count,
            upserted_id: None,
        })
    }

    /// Delete a single document matching the query filter
    ///
    /// # Arguments
    ///
    /// * `filter` - Query filter to match documents
    ///
    /// # Returns
    ///
    /// `DeleteResult` with deleted count
    pub fn delete_one(&self, filter: Document) -> CollectionResult<DeleteResult> {
        self.delete_one_with_options(filter, DeleteOptions::default())
    }

    pub fn find_one_and_delete(
        &self,
        filter: Document,
        options: DeleteOptions,
        projection: Option<Document>,
        sort: Option<Document>,
    ) -> CollectionResult<Option<Document>> {
        if let Some(ref projection) = projection {
            project_find(Vec::new(), projection)?;
        }
        self.with_batched_write(|col| {
            let before = if let Some(sort) = sort {
                col.find_one_with_options(
                    filter,
                    FindOptions {
                        sort: Some(sort),
                        ..Default::default()
                    },
                )?
            } else {
                let mut cursor = col.cursor()?;
                let mut found = None;
                loop {
                    match cursor.next() {
                        Ok(()) => {}
                        Err(crate::storage::StorageError::NotFound(_)) => break,
                        Err(err) => return Err(err.into()),
                    }
                    let doc = deserialize_document(&cursor.get_value_raw()?)?;
                    if eval_query(&doc, &filter).map_err(CollectionError::QueryError)? {
                        found = Some(doc);
                        break;
                    }
                }
                found
            };
            if let Some(doc) = before {
                let id = doc
                    .get("_id")
                    .cloned()
                    .ok_or(CollectionError::MissingIdError)?;
                let image = match projection {
                    Some(projection) => project_find(vec![doc], &projection)?.pop(),
                    None => Some(doc),
                };
                col.delete_one_inner(bson::doc! { "_id": id }, options)?;
                Ok(image)
            } else {
                Ok(None)
            }
        })
    }

    pub fn delete_one_with_options(
        &self,
        filter: Document,
        options: DeleteOptions,
    ) -> CollectionResult<DeleteResult> {
        self.with_batched_write(|col| col.delete_one_inner(filter, options))
    }

    fn delete_one_inner(
        &self,
        filter: Document,
        options: DeleteOptions,
    ) -> CollectionResult<DeleteResult> {
        let mut cursor = self.cursor()?;
        let mut deleted_count = 0;

        if cursor.next().is_err() {
            return Ok(DeleteResult { deleted_count });
        }

        loop {
            let doc_bytes = cursor.get_value_raw()?;
            let doc = deserialize_document(&doc_bytes)?;
            let matches = eval_query(&doc, &filter).map_err(CollectionError::QueryError)?;

            if matches {
                let id = doc
                    .get("_id")
                    .cloned()
                    .ok_or(CollectionError::MissingIdError)?;
                self.remove_from_indexes(&doc)?;
                cursor.remove()?;
                deleted_count += 1;
                self.append_oplog_if_enabled("delete", id, None, options.internal, None)?;
                break;
            }

            if cursor.next().is_err() {
                break;
            }
        }

        Ok(DeleteResult { deleted_count })
    }

    /// Delete all documents matching the query filter
    ///
    /// # Arguments
    ///
    /// * `filter` - Query filter to match documents
    ///
    /// # Returns
    ///
    /// `DeleteResult` with deleted count
    pub fn delete_many(&self, filter: Document) -> CollectionResult<DeleteResult> {
        self.delete_many_with_options(filter, DeleteOptions::default())
    }

    pub fn delete_many_with_options(
        &self,
        filter: Document,
        options: DeleteOptions,
    ) -> CollectionResult<DeleteResult> {
        self.with_batched_write(|col| col.delete_many_inner(filter, options))
    }

    fn delete_many_inner(
        &self,
        filter: Document,
        options: DeleteOptions,
    ) -> CollectionResult<DeleteResult> {
        let mut cursor = self.cursor()?;
        let mut deleted_count = 0;

        if cursor.next().is_err() {
            return Ok(DeleteResult { deleted_count });
        }

        loop {
            let doc_bytes = cursor.get_value_raw()?;
            let doc = deserialize_document(&doc_bytes)?;
            let matches = eval_query(&doc, &filter).map_err(CollectionError::QueryError)?;

            if matches {
                let id = doc
                    .get("_id")
                    .cloned()
                    .ok_or(CollectionError::MissingIdError)?;
                self.remove_from_indexes(&doc)?;
                cursor.remove()?;
                deleted_count += 1;
                self.append_oplog_if_enabled("delete", id, None, options.internal, None)?;
            }

            if cursor.next().is_err() {
                break;
            }
        }

        Ok(DeleteResult { deleted_count })
    }

    /// Count documents matching the query filter
    ///
    /// # Arguments
    ///
    /// * `filter` - Optional query filter (None or empty document matches all)
    ///
    /// # Returns
    ///
    /// Number of matching documents
    pub fn count_documents(&self, filter: Option<Document>) -> CollectionResult<u64> {
        let filter = filter.unwrap_or_default();
        let mut count = 0;
        let mut cursor = self.cursor()?;

        if cursor.next().is_err() {
            return Ok(0);
        }

        loop {
            let doc_bytes = cursor.get_value_raw()?;
            let doc = deserialize_document(&doc_bytes)?;
            let matches = eval_query(&doc, &filter).map_err(CollectionError::QueryError)?;

            if matches {
                count += 1;
            }

            if cursor.next().is_err() {
                break;
            }
        }

        Ok(count)
    }
}
