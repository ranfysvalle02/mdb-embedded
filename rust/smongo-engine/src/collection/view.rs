use bson::{Bson, Document};

use super::{
    deserialize_document, ensure_id, extract_id_string, serialize_document, Collection,
    CollectionError, CollectionResult, DeleteResult, FindOptions, InsertOneResult, UpdateResult,
};
use crate::index::{extract_index_key_with_collation, resolve_index_type, IndexSpec, IndexType};
use crate::query::eval_query;
use crate::storage::{DefaultSession, StorageCursor, StorageResult, StorageSession};
use crate::update::apply_update;

/// A collection handle that borrows a shared [`StorageSession`] from a
/// [`TransactionSession`](crate::database::TransactionSession).
///
/// Provides the same core CRUD surface as [`Collection`], but multiple
/// `CollectionView`s can share one session for atomic multi-collection writes.
pub struct CollectionView<'a, S: StorageSession = DefaultSession> {
    session: &'a S,
    table_name: String,
    collection_name: String,
}

impl<'a, S: StorageSession> CollectionView<'a, S> {
    pub fn find_one_and_update(
        &self,
        filter: Document,
        update: Document,
        upsert: bool,
        return_after: bool,
        projection: Option<Document>,
    ) -> CollectionResult<Option<Document>> {
        self.find_one_and_update_with_options(
            filter,
            update,
            upsert,
            return_after,
            projection,
            None,
        )
        .map(|(image, _)| image)
    }

    pub fn find_one_and_update_with_options(
        &self,
        filter: Document,
        update: Document,
        upsert: bool,
        return_after: bool,
        projection: Option<Document>,
        sort: Option<Document>,
    ) -> CollectionResult<(Option<Document>, UpdateResult)> {
        if let Some(ref projection) = projection {
            super::crud::project_find(Vec::new(), projection)?;
        }
        self.session.with_savepoint(|| {
            let before = self.find_one_sorted(filter.clone(), sort)?;
            let (image, result) = if let Some(before) = before {
                let id = before
                    .get("_id")
                    .cloned()
                    .ok_or(CollectionError::MissingIdError)?;
                let id_filter = bson::doc! { "_id": id };
                let result = self.update_one(id_filter.clone(), update)?;
                let image = if return_after {
                    self.find_one(id_filter)?
                } else {
                    Some(before)
                };
                (image, result)
            } else if upsert {
                let doc = super::crud::build_upsert_document(&filter, &update)?;
                let inserted = self.insert_one(doc.clone())?;
                (
                    return_after.then_some(doc),
                    UpdateResult {
                        matched_count: 0,
                        modified_count: 0,
                        upserted_id: Some(inserted.inserted_id),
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
            let image = match (image, projection) {
                (Some(doc), Some(projection)) => {
                    super::crud::project_find(vec![doc], &projection).map(|mut docs| docs.pop())
                }
                (image, _) => Ok(image),
            }?;
            Ok((image, result))
        })
    }

    pub fn find_one_and_replace(
        &self,
        filter: Document,
        replacement: Document,
        upsert: bool,
        return_after: bool,
    ) -> CollectionResult<Option<Document>> {
        self.find_one_and_replace_with_options(
            filter,
            replacement,
            upsert,
            return_after,
            FindOptions::default(),
        )
        .map(|(image, _)| image)
    }

    pub fn find_one_and_replace_with_options(
        &self,
        filter: Document,
        mut replacement: Document,
        upsert: bool,
        return_after: bool,
        options: FindOptions,
    ) -> CollectionResult<(Option<Document>, UpdateResult)> {
        if replacement.keys().any(|key| key.starts_with('$')) {
            return Err(CollectionError::UpdateError(
                "replacement cannot contain update operators".into(),
            ));
        }
        if let Some(ref projection) = options.projection {
            super::crud::project_find(Vec::new(), projection)?;
        }
        self.session.with_savepoint(|| {
            let before = self.find_one_sorted(filter.clone(), options.sort)?;
            let existing_id = before.as_ref().and_then(|doc| doc.get("_id").cloned());
            let filter_id = super::extract_equality_fields(&filter).get("_id").cloned();
            if let Some(id) = existing_id.as_ref().or(filter_id.as_ref()) {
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
                if modified != 0 {
                    self.delete_one(bson::doc! { "_id": id })?;
                    self.insert_one(replacement.clone())?;
                }
                (
                    Some(if return_after { replacement } else { before }),
                    UpdateResult {
                        matched_count: 1,
                        modified_count: modified,
                        upserted_id: None,
                    },
                )
            } else if upsert {
                ensure_id(&mut replacement);
                let inserted = self.insert_one(replacement.clone())?;
                (
                    return_after.then_some(replacement),
                    UpdateResult {
                        matched_count: 0,
                        modified_count: 0,
                        upserted_id: Some(inserted.inserted_id),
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
            let image = match (image, options.projection) {
                (Some(doc), Some(projection)) => {
                    super::crud::project_find(vec![doc], &projection)?.pop()
                }
                (image, _) => image,
            };
            Ok((image, result))
        })
    }

    fn find_one_sorted(
        &self,
        filter: Document,
        sort: Option<Document>,
    ) -> CollectionResult<Option<Document>> {
        if let Some(sort) = sort {
            Ok(
                crate::aggregation::stages::stage_sort(self.find(filter)?, &Bson::Document(sort))
                    .map_err(|e| CollectionError::Other(e.to_string()))?
                    .into_iter()
                    .next(),
            )
        } else {
            self.find_one(filter)
        }
    }

    pub fn find_one_and_delete(
        &self,
        filter: Document,
        projection: Option<Document>,
        sort: Option<Document>,
    ) -> CollectionResult<Option<Document>> {
        if let Some(ref projection) = projection {
            super::crud::project_find(Vec::new(), projection)?;
        }
        let doc = self.find_one_sorted(filter, sort)?;
        let Some(doc) = doc else {
            return Ok(None);
        };
        let id = doc
            .get("_id")
            .cloned()
            .ok_or(CollectionError::MissingIdError)?;
        let result = match projection {
            Some(projection) => super::crud::project_find(vec![doc], &projection)?.pop(),
            None => Some(doc),
        };
        self.delete_one(bson::doc! { "_id": id })?;
        Ok(result)
    }

    /// Create a view backed by the given session.
    pub fn new(session: &'a S, _name: &str, table_uri: &str) -> CollectionResult<Self> {
        session.create_table(table_uri)?;
        Ok(CollectionView {
            session,
            table_name: table_uri.to_string(),
            collection_name: table_uri.to_string(),
        })
    }

    fn cursor(&self) -> StorageResult<S::Cursor> {
        self.session.open_cursor(&self.table_name)
    }

    fn list_indexes(&self) -> CollectionResult<Vec<IndexSpec>> {
        let meta_table = format!("{}.indexes_metadata", self.collection_name);
        let mut meta_cursor = match self.session.open_cursor(&meta_table) {
            Ok(c) => c,
            Err(crate::storage::StorageError::NotFound(_)) => return Ok(vec![]),
            Err(err) => return Err(err.into()),
        };
        let mut indexes = Vec::new();
        while Collection::<S>::advance_index_cursor(&mut meta_cursor)? {
            let bytes = meta_cursor.get_value_raw()?;
            let spec: IndexSpec = bson::from_slice(&bytes)
                .map_err(|e| CollectionError::Other(format!("index spec: {}", e)))?;
            indexes.push(spec);
        }
        Ok(indexes)
    }

    fn insert_into_indexes(&self, doc: &Document) -> CollectionResult<()> {
        let indexes = self.list_indexes()?;
        let id_str = extract_id_string(doc)?;
        for spec in indexes {
            if resolve_index_type(&spec.keys, &spec.options) == IndexType::BTree {
                let idx_table = format!("{}.idx_{}", self.collection_name, spec.name);
                let mut idx_cursor = self.session.open_cursor(&idx_table)?;
                let collation = spec
                    .options
                    .collation
                    .as_ref()
                    .map(crate::collation::Collation::from_doc);
                let key_bytes =
                    extract_index_key_with_collation(doc, &spec.keys, collation.as_ref());
                if spec.options.unique
                    && Collection::<S>::index_has_key(
                        &mut idx_cursor,
                        &mut self.cursor()?,
                        &key_bytes,
                        doc,
                        &spec.keys,
                        collation.as_ref(),
                    )?
                {
                    let fields: Vec<&str> = spec.keys.keys().map(|s| s.as_str()).collect();
                    return Err(CollectionError::UniqueConstraintViolation(format!(
                        "Duplicate key for index '{}' on fields: {}",
                        spec.name,
                        fields.join(", ")
                    )));
                }
                Collection::<S>::insert_index_entry(&mut idx_cursor, &key_bytes, &id_str)?;
            }
        }
        Ok(())
    }

    fn remove_from_indexes(&self, doc: &Document) -> CollectionResult<()> {
        let indexes = self.list_indexes()?;
        let id_str = extract_id_string(doc)?;
        for spec in indexes {
            if resolve_index_type(&spec.keys, &spec.options) == IndexType::BTree {
                let idx_table = format!("{}.idx_{}", self.collection_name, spec.name);
                let mut idx_cursor = self.session.open_cursor(&idx_table)?;
                let collation = spec
                    .options
                    .collation
                    .as_ref()
                    .map(crate::collation::Collation::from_doc);
                let key_bytes =
                    extract_index_key_with_collation(doc, &spec.keys, collation.as_ref());
                Collection::<S>::remove_index_entry(&mut idx_cursor, &key_bytes, &id_str)?;
            }
        }
        Ok(())
    }

    pub fn insert_one(&self, mut document: Document) -> CollectionResult<InsertOneResult> {
        self.session.with_savepoint(|| {
            let inserted_id = ensure_id(&mut document);
            let key_str = extract_id_string(&document)?;
            let mut cursor = self.cursor()?;
            cursor.set_key_str(&key_str);
            match cursor.search() {
                Ok(()) => {
                    return Err(CollectionError::UniqueConstraintViolation(format!(
                        "duplicate _id: {inserted_id}"
                    )))
                }
                Err(crate::storage::StorageError::NotFound(_)) => {}
                Err(err) => return Err(CollectionError::from(err)),
            }
            self.insert_into_indexes(&document)?;
            let doc_bytes = serialize_document(&document)?;
            cursor.set_key_str(&key_str);
            cursor.set_value_raw(&doc_bytes);
            cursor.insert()?;
            Ok(InsertOneResult { inserted_id })
        })
    }

    pub fn find_one(&self, filter: Document) -> CollectionResult<Option<Document>> {
        let mut cursor = self.cursor()?;
        while Collection::<S>::advance_index_cursor(&mut cursor)? {
            let doc_bytes = cursor.get_value_raw()?;
            let doc = deserialize_document(&doc_bytes)?;
            if eval_query(&doc, &filter).map_err(CollectionError::QueryError)? {
                return Ok(Some(doc));
            }
        }
        Ok(None)
    }

    pub fn find(&self, filter: Document) -> CollectionResult<Vec<Document>> {
        let mut results = Vec::new();
        let mut cursor = self.cursor()?;
        while Collection::<S>::advance_index_cursor(&mut cursor)? {
            let doc_bytes = cursor.get_value_raw()?;
            let doc = deserialize_document(&doc_bytes)?;
            if eval_query(&doc, &filter).map_err(CollectionError::QueryError)? {
                results.push(doc);
            }
        }
        Ok(results)
    }

    pub fn update_one(&self, filter: Document, update: Document) -> CollectionResult<UpdateResult> {
        self.session.with_savepoint(|| {
            let mut cursor = self.cursor()?;
            while Collection::<S>::advance_index_cursor(&mut cursor)? {
                let doc_bytes = cursor.get_value_raw()?;
                let mut doc = deserialize_document(&doc_bytes)?;
                if eval_query(&doc, &filter).map_err(CollectionError::QueryError)? {
                    let original = doc.clone();
                    apply_update(&mut doc, &update).map_err(CollectionError::UpdateError)?;
                    if doc.get("_id") != original.get("_id") {
                        return Err(CollectionError::UpdateError(
                            "cannot modify immutable field _id".into(),
                        ));
                    }
                    if doc != original {
                        self.remove_from_indexes(&original)?;
                        self.insert_into_indexes(&doc)?;
                        let updated_bytes = serialize_document(&doc)?;
                        cursor.set_value_raw(&updated_bytes);
                        cursor.update()?;
                        return Ok(UpdateResult {
                            matched_count: 1,
                            modified_count: 1,
                            upserted_id: None,
                        });
                    }
                    return Ok(UpdateResult {
                        matched_count: 1,
                        modified_count: 0,
                        upserted_id: None,
                    });
                }
            }
            Ok(UpdateResult {
                matched_count: 0,
                modified_count: 0,
                upserted_id: None,
            })
        })
    }

    pub fn update_many(
        &self,
        filter: Document,
        update: Document,
    ) -> CollectionResult<UpdateResult> {
        self.session.with_savepoint(|| {
            let mut cursor = self.cursor()?;
            let mut matched = 0u64;
            let mut modified = 0u64;
            while Collection::<S>::advance_index_cursor(&mut cursor)? {
                let doc_bytes = cursor.get_value_raw()?;
                let mut doc = deserialize_document(&doc_bytes)?;
                if eval_query(&doc, &filter).map_err(CollectionError::QueryError)? {
                    matched += 1;
                    let original = doc.clone();
                    apply_update(&mut doc, &update).map_err(CollectionError::UpdateError)?;
                    if doc.get("_id") != original.get("_id") {
                        return Err(CollectionError::UpdateError(
                            "cannot modify immutable field _id".into(),
                        ));
                    }
                    if doc != original {
                        modified += 1;
                        self.remove_from_indexes(&original)?;
                        self.insert_into_indexes(&doc)?;
                        let updated_bytes = serialize_document(&doc)?;
                        cursor.set_value_raw(&updated_bytes);
                        cursor.update()?;
                    }
                }
            }
            Ok(UpdateResult {
                matched_count: matched,
                modified_count: modified,
                upserted_id: None,
            })
        })
    }

    pub fn delete_one(&self, filter: Document) -> CollectionResult<DeleteResult> {
        self.session.with_savepoint(|| {
            let mut cursor = self.cursor()?;
            while Collection::<S>::advance_index_cursor(&mut cursor)? {
                let doc_bytes = cursor.get_value_raw()?;
                let doc = deserialize_document(&doc_bytes)?;
                if eval_query(&doc, &filter).map_err(CollectionError::QueryError)? {
                    self.remove_from_indexes(&doc)?;
                    cursor.remove()?;
                    return Ok(DeleteResult { deleted_count: 1 });
                }
            }
            Ok(DeleteResult { deleted_count: 0 })
        })
    }

    pub fn delete_many(&self, filter: Document) -> CollectionResult<DeleteResult> {
        self.session.with_savepoint(|| {
            let mut cursor = self.cursor()?;
            let mut deleted = 0u64;
            while Collection::<S>::advance_index_cursor(&mut cursor)? {
                let doc_bytes = cursor.get_value_raw()?;
                let doc = deserialize_document(&doc_bytes)?;
                if eval_query(&doc, &filter).map_err(CollectionError::QueryError)? {
                    self.remove_from_indexes(&doc)?;
                    cursor.remove()?;
                    deleted += 1;
                }
            }
            Ok(DeleteResult {
                deleted_count: deleted,
            })
        })
    }

    pub fn count_documents(&self, filter: Option<Document>) -> CollectionResult<u64> {
        let filter = filter.unwrap_or_default();
        let mut count = 0;
        let mut cursor = self.cursor()?;
        while cursor.next().is_ok() {
            let doc_bytes = cursor.get_value_raw()?;
            let doc = deserialize_document(&doc_bytes)?;
            if eval_query(&doc, &filter).map_err(CollectionError::QueryError)? {
                count += 1;
            }
        }
        Ok(count)
    }

    /// Run an aggregation pipeline over the view's snapshot.
    ///
    /// Loads all documents from the underlying table, then pipes them through
    /// the engine's in-memory aggregation framework.
    pub fn aggregate(&self, pipeline: Vec<Document>) -> CollectionResult<Vec<Document>> {
        let mut docs = Vec::new();
        let mut cursor = self.cursor()?;
        while cursor.next().is_ok() {
            let doc_bytes = cursor.get_value_raw()?;
            let doc = deserialize_document(&doc_bytes)?;
            docs.push(doc);
        }
        crate::aggregation::aggregate(docs, &pipeline)
            .map_err(|e| CollectionError::Other(e.to_string()))
    }
}
