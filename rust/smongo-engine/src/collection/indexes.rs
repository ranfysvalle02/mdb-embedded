use bigdecimal::BigDecimal;
use bson::{Bson, Document};
use num_bigint::BigInt;

use super::{
    deserialize_document, extract_id_string, Collection, CollectionError, CollectionResult,
};
#[cfg(not(target_arch = "wasm32"))]
use crate::index::twodsphere_index_key;
use crate::index::{
    extract_index_key, extract_index_key_with_collation, generate_index_name, is_2dsphere_keys,
    validate_custom_index_name, IndexOptions, IndexSpec,
};
use crate::storage::{StorageCursor, StorageSession};

fn numeric_key(value: &Bson) -> CollectionResult<Option<String>> {
    let number = match value {
        Bson::Int32(n) => BigDecimal::from(*n),
        Bson::Int64(n) => BigDecimal::from(*n),
        Bson::Double(n) if n.is_nan() => return Ok(Some("NaN".into())),
        Bson::Double(n) if n.is_infinite() => {
            return Ok(Some(
                if n.is_sign_negative() {
                    "-Infinity"
                } else {
                    "Infinity"
                }
                .into(),
            ));
        }
        Bson::Double(n) => {
            // An IEEE-754 value is significand * 2^exponent; negative
            // exponents become significand * 5^-exponent / 10^-exponent.
            let bits = n.to_bits();
            let exponent_bits = ((bits >> 52) & 0x7ff) as i32;
            let fraction = bits & ((1u64 << 52) - 1);
            let (significand, exponent) = if exponent_bits == 0 {
                (fraction, -1074)
            } else {
                (fraction | (1u64 << 52), exponent_bits - 1023 - 52)
            };
            let mut coefficient = BigInt::from(significand);
            if n.is_sign_negative() {
                coefficient = -coefficient;
            }
            if exponent >= 0 {
                BigDecimal::new(coefficient << exponent as usize, 0)
            } else {
                let scale = (-exponent) as u32;
                BigDecimal::new(coefficient * BigInt::from(5u8).pow(scale), i64::from(scale))
            }
        }
        Bson::Decimal128(n) => {
            let text = n.to_string();
            if text.contains("NaN") {
                return Ok(Some("NaN".into()));
            }
            if text == "Infinity" || text == "-Infinity" {
                return Ok(Some(text));
            }
            text.parse::<BigDecimal>()
                .map_err(|e| CollectionError::Other(format!("invalid Decimal128: {e}")))?
        }
        _ => return Ok(None),
    };
    Ok(Some(number.normalized().to_string()))
}

fn canonical_index_value(
    value: &Bson,
    collation: Option<&crate::collation::Collation>,
) -> CollectionResult<Bson> {
    let mut tagged = Document::new();
    if let Some(number) = numeric_key(value)? {
        tagged.insert("number", number);
    } else {
        match value {
            Bson::Array(values) => {
                let values = values
                    .iter()
                    .map(|value| canonical_index_value(value, collation))
                    .collect::<CollectionResult<Vec<_>>>()?;
                tagged.insert("array", values);
            }
            Bson::Document(fields) => {
                let mut values = Vec::with_capacity(fields.len());
                for (key, value) in fields {
                    values.push(Bson::Document(bson::doc! {
                        "key": key,
                        "value": canonical_index_value(value, collation)?,
                    }));
                }
                tagged.insert("document", values);
            }
            Bson::String(value) => match collation {
                Some(collation) => {
                    tagged.insert(
                        "string",
                        Bson::Binary(bson::Binary {
                            subtype: bson::spec::BinarySubtype::Generic,
                            bytes: collation.index_key_bytes(value),
                        }),
                    );
                }
                None => {
                    tagged.insert("value", value.clone());
                }
            },
            other => {
                tagged.insert("value", other.clone());
            }
        }
    }
    Ok(Bson::Document(tagged))
}

impl<S: StorageSession> Collection<S> {
    // ============================================================
    // INDEX OPERATIONS
    // ============================================================

    /// Create an index on the collection
    ///
    /// # Arguments
    ///
    /// * `keys` - Index key specification (e.g., `doc! { "email": 1 }` for ascending, -1 for descending)
    /// * `options` - Optional index options (unique, sparse, etc.)
    ///
    /// # Returns
    ///
    /// Index name
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Single-field index
    /// collection.create_index(doc! { "email": 1 }, None)?;
    ///
    /// // Compound index
    /// collection.create_index(doc! { "age": 1, "name": -1 }, None)?;
    ///
    /// // Unique index
    /// collection.create_index(
    ///     doc! { "username": 1 },
    ///     Some(IndexOptions { unique: true, ..Default::default() })
    /// )?;
    /// ```
    pub fn create_index(
        &self,
        keys: Document,
        options: Option<IndexOptions>,
    ) -> CollectionResult<String> {
        if keys.is_empty() {
            return Err(CollectionError::InvalidIndexSpec(
                "Index keys cannot be empty".to_string(),
            ));
        }

        let mut opts = options.clone().unwrap_or_default();
        let index_name = match opts.name.take() {
            Some(n) => {
                let t = n.trim();
                if t.is_empty() {
                    generate_index_name(&keys)
                } else {
                    validate_custom_index_name(t).map_err(CollectionError::InvalidIndexSpec)?;
                    t.to_string()
                }
            }
            None => generate_index_name(&keys),
        };
        if is_2dsphere_keys(&keys) {
            #[cfg(target_arch = "wasm32")]
            {
                return Err(CollectionError::InvalidIndexSpec(
                    "2dsphere index is not supported on wasm32".to_string(),
                ));
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                if keys.len() != 1 {
                    return Err(CollectionError::InvalidIndexSpec(
                        "2dsphere index must be defined on exactly one field".to_string(),
                    ));
                }
                if opts.unique {
                    return Err(CollectionError::InvalidIndexSpec(
                        "unique 2dsphere indexes are not supported".to_string(),
                    ));
                }
            }
        }

        let index_table_name = format!("{}.idx_{}", self.collection_name, index_name);

        let existing = self.list_indexes()?;
        if let Some(spec) = existing.iter().find(|s| s.name == index_name) {
            if spec.keys == keys {
                return Ok(index_name);
            }
            return Err(CollectionError::IndexAlreadyExists(index_name));
        }

        self.session
            .begin_transaction()
            .map_err(CollectionError::from)?;

        let result = (|| -> CollectionResult<String> {
            self.session.create_table(&index_table_name)?;

            let metadata_table = format!("{}.indexes_metadata", self.collection_name);
            self.session.create_table(&metadata_table)?;

            let index_spec = IndexSpec {
                name: index_name.clone(),
                keys: keys.clone(),
                options: opts,
            };

            let spec_bytes = bson::to_vec(&index_spec).map_err(|e| {
                CollectionError::Other(format!("Failed to serialize index spec: {}", e))
            })?;

            let mut metadata_cursor = self.session.open_cursor(&metadata_table)?;
            metadata_cursor.set_key_str(&index_name);
            metadata_cursor.set_value_raw(&spec_bytes);
            metadata_cursor.insert()?;

            self.rebuild_index(&index_name, &keys, &index_spec.options)?;

            let payload = bson::to_document(&index_spec).ok();
            self.append_oplog_if_enabled(
                "index_create",
                Bson::String(index_name.clone()),
                payload,
                false,
                None,
            )?;

            Ok(index_name)
        })();

        self.invalidate_index_cache();
        match &result {
            Ok(_) => {
                self.session
                    .commit_transaction()
                    .map_err(CollectionError::from)?;
            }
            Err(_) => {
                let _ = self.session.rollback_transaction();
            }
        }

        result
    }

    /// Drop an index from the collection
    ///
    /// # Arguments
    ///
    /// * `index_name` - Name of the index to drop (or "*" to drop all indexes)
    ///
    /// # Example
    ///
    /// ```ignore
    /// collection.drop_index("email_1")?;
    /// collection.drop_index("*")?; // Drop all indexes
    /// ```
    pub fn drop_index(&self, index_name: &str) -> CollectionResult<()> {
        if index_name == "*" {
            let indexes = self.list_indexes()?;
            for spec in indexes {
                if spec.name != "_id_" {
                    self.drop_index(&spec.name)?;
                }
            }
            return Ok(());
        }

        let drop_session = self.session.open_sibling_session()?;
        let index_table_name = format!("{}.idx_{}", self.collection_name, index_name);
        drop_session.drop_table(&index_table_name)?;

        let metadata_table = format!("{}.indexes_metadata", self.collection_name);
        let mut metadata_cursor = self.session.open_cursor(&metadata_table)?;
        metadata_cursor.set_key_str(index_name);
        if metadata_cursor.search().is_ok() {
            metadata_cursor.remove()?;
        }

        self.invalidate_index_cache();

        self.append_oplog_if_enabled(
            "index_drop",
            Bson::String(index_name.to_string()),
            None,
            false,
            None,
        )?;

        Ok(())
    }

    /// List all indexes on the collection
    ///
    /// # Returns
    ///
    /// Vector of IndexSpec describing each index
    ///
    /// # Example
    ///
    /// ```ignore
    /// let indexes = collection.list_indexes()?;
    /// for idx in indexes {
    ///     println!("Index: {}, Keys: {:?}", idx.name, idx.keys);
    /// }
    /// ```
    pub fn list_indexes(&self) -> CollectionResult<Vec<IndexSpec>> {
        // Fast path: return cached index list if available.
        if let Some(ref cached) = *self.index_cache.borrow() {
            return Ok(cached.clone());
        }

        let metadata_table = format!("{}.indexes_metadata", self.collection_name);

        let mut metadata_cursor = match self.session.open_cursor(&metadata_table) {
            Ok(cursor) => cursor,
            Err(_) => {
                return Ok(vec![]);
            }
        };

        let mut indexes = Vec::new();

        if metadata_cursor.next().is_ok() {
            loop {
                let spec_bytes = metadata_cursor.get_value_raw()?;
                let index_spec: IndexSpec = bson::from_slice(&spec_bytes).map_err(|e| {
                    CollectionError::Other(format!("Failed to deserialize index spec: {}", e))
                })?;
                indexes.push(index_spec);

                if metadata_cursor.next().is_err() {
                    break;
                }
            }
        }

        // Populate cache for subsequent calls in the same operation.
        *self.index_cache.borrow_mut() = Some(indexes.clone());

        Ok(indexes)
    }

    /// Invalidate the cached index list (called after index creation/deletion).
    fn invalidate_index_cache(&self) {
        *self.index_cache.borrow_mut() = None;
    }

    /// Clear all entries from a secondary index table (metadata unchanged).
    fn clear_index_table(&self, index_name: &str) -> CollectionResult<()> {
        let index_table_name = format!("{}.idx_{}", self.collection_name, index_name);
        let mut index_cursor = self.session.open_cursor(&index_table_name)?;
        let mut keys: Vec<Vec<u8>> = Vec::new();
        while Self::advance_index_cursor(&mut index_cursor)? {
            keys.push(index_cursor.get_key_raw()?);
        }
        for k in keys {
            index_cursor.set_key_raw(&k);
            index_cursor.search()?;
            index_cursor.remove()?;
        }
        Ok(())
    }

    /// Rebuild every secondary index from collection data (`_id_` unchanged).
    ///
    /// Returns the number of secondary indexes rebuilt.
    pub fn rebuild_all_indexes(&self) -> CollectionResult<i64> {
        self.with_batched_write(|col| {
            let indexes = col.list_indexes()?;
            let mut n: i64 = 0;
            for spec in indexes {
                if spec.name == "_id_" {
                    continue;
                }
                col.clear_index_table(&spec.name)?;
                col.rebuild_index(&spec.name, &spec.keys, &spec.options)?;
                n += 1;
            }
            Ok(n)
        })
    }

    // ============================================================
    // INTERNAL INDEX MAINTENANCE
    // ============================================================

    pub(super) fn advance_index_cursor<C: StorageCursor>(cursor: &mut C) -> CollectionResult<bool> {
        match cursor.next() {
            Ok(()) => Ok(true),
            Err(crate::storage::StorageError::NotFound(_)) => Ok(false),
            Err(err) => Err(err.into()),
        }
    }

    /// Check candidate entries against their documents, including collision slots.
    pub(super) fn index_has_key<C: StorageCursor>(
        cursor: &mut C,
        data_cursor: &mut C,
        prefix: &[u8],
        document: &Document,
        keys: &Document,
        collation: Option<&crate::collation::Collation>,
    ) -> CollectionResult<bool> {
        let scan_all = keys.keys().any(|field| {
            matches!(
                crate::paths::get_value(document, field),
                Some(Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) | Bson::Decimal128(_))
            )
        });
        if scan_all {
            match cursor.next() {
                Ok(()) => {}
                Err(crate::storage::StorageError::NotFound(_)) => return Ok(false),
                Err(err) => return Err(err.into()),
            }
        } else {
            cursor.set_key_raw(prefix);
            match cursor.search_near() {
                Ok(exact) if exact < 0 => match cursor.next() {
                    Ok(()) => {}
                    Err(crate::storage::StorageError::NotFound(_)) => return Ok(false),
                    Err(err) => return Err(err.into()),
                },
                Ok(_) => {}
                Err(crate::storage::StorageError::NotFound(_)) => return Ok(false),
                Err(err) => return Err(err.into()),
            }
        }
        loop {
            let found = cursor.get_key_raw()?;
            if !scan_all && !found.starts_with(prefix) {
                return Ok(false);
            }
            let id = cursor.get_value_str()?;
            data_cursor.set_key_str(&id);
            data_cursor.search()?;
            let doc = deserialize_document(&data_cursor.get_value_raw()?)?;
            if (scan_all || extract_index_key_with_collation(&doc, keys, collation) == prefix)
                && Self::index_values_equal(&doc, document, keys, collation)?
            {
                return Ok(true);
            }
            match cursor.next() {
                Ok(()) => {}
                Err(crate::storage::StorageError::NotFound(_)) => return Ok(false),
                Err(err) => return Err(err.into()),
            }
        }
    }

    fn index_values_equal(
        left: &Document,
        right: &Document,
        keys: &Document,
        collation: Option<&crate::collation::Collation>,
    ) -> CollectionResult<bool> {
        fn integer_double_equal(integer: i64, double: f64) -> bool {
            double.is_finite()
                && double.fract() == 0.0
                && double >= i64::MIN as f64
                && double < -(i64::MIN as f64)
                && double as i64 == integer
        }

        for field in keys.keys() {
            let a = crate::paths::get_value(left, field);
            let b = crate::paths::get_value(right, field);
            let equal = match (a, b) {
                (Some(Bson::String(a)), Some(Bson::String(b))) => match collation {
                    Some(c) => c.index_key_bytes(a) == c.index_key_bytes(b),
                    None => a == b,
                },
                (Some(Bson::Int32(a)), Some(Bson::Int64(b)))
                | (Some(Bson::Int64(b)), Some(Bson::Int32(a))) => i64::from(*a) == *b,
                (Some(Bson::Int32(a)), Some(Bson::Double(b)))
                | (Some(Bson::Double(b)), Some(Bson::Int32(a))) => {
                    integer_double_equal(i64::from(*a), *b)
                }
                (Some(Bson::Int64(a)), Some(Bson::Double(b)))
                | (Some(Bson::Double(b)), Some(Bson::Int64(a))) => integer_double_equal(*a, *b),
                (Some(Bson::Double(a)), Some(Bson::Double(b))) => {
                    a == b || (a.is_nan() && b.is_nan())
                }
                (Some(a @ (Bson::Array(_) | Bson::Document(_))), Some(b)) => {
                    canonical_index_value(a, collation)? == canonical_index_value(b, collation)?
                }
                (Some(a), Some(b)) => match (numeric_key(a)?, numeric_key(b)?) {
                    (Some(a), Some(b)) => a == b,
                    (None, None) => a == b,
                    _ => false,
                },
                _ => a == b,
            };
            if !equal {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn unique_rebuild_key(
        document: &Document,
        keys: &Document,
        collation: Option<&crate::collation::Collation>,
    ) -> CollectionResult<Vec<u8>> {
        let mut fields = Vec::with_capacity(keys.len());
        for field in keys.keys() {
            let mut item = Document::new();
            if let Some(value) = crate::paths::get_value(document, field) {
                item.insert("value", canonical_index_value(value, collation)?);
            }
            fields.push(Bson::Document(item));
        }
        let mut key = Document::new();
        key.insert("fields", fields);
        bson::to_vec(&key)
            .map_err(|e| CollectionError::Other(format!("Failed to encode unique index key: {e}")))
    }

    /// Keep legacy keys where possible; append zero bytes when a slot is occupied.
    pub(super) fn insert_index_entry<C: StorageCursor>(
        cursor: &mut C,
        index_key: &[u8],
        id: &str,
    ) -> CollectionResult<()> {
        let mut key = index_key.to_vec();
        key.extend_from_slice(id.as_bytes());
        loop {
            cursor.set_key_raw(&key);
            match cursor.search() {
                Ok(()) if cursor.get_value_str()? != id => key.push(0),
                Ok(()) | Err(crate::storage::StorageError::NotFound(_)) => {
                    cursor.set_key_raw(&key);
                    cursor.set_value_str(id);
                    cursor.insert()?;
                    return Ok(());
                }
                Err(err) => return Err(err.into()),
            }
        }
    }

    pub(super) fn remove_index_entry<C: StorageCursor>(
        cursor: &mut C,
        index_key: &[u8],
        id: &str,
    ) -> CollectionResult<()> {
        let mut key = index_key.to_vec();
        key.extend_from_slice(id.as_bytes());
        cursor.set_key_raw(&key);
        match cursor.search_near() {
            Ok(exact) if exact < 0 => match cursor.next() {
                Ok(()) => {}
                Err(crate::storage::StorageError::NotFound(_)) => return Ok(()),
                Err(err) => return Err(err.into()),
            },
            Ok(_) => {}
            Err(crate::storage::StorageError::NotFound(_)) => return Ok(()),
            Err(err) => return Err(err.into()),
        }
        loop {
            let found = cursor.get_key_raw()?;
            if !found.starts_with(&key) {
                return Ok(());
            }
            if cursor.get_value_str()? == id {
                cursor.set_key_raw(&found);
                cursor.remove()?;
                return Ok(());
            }
            match cursor.next() {
                Ok(()) => {}
                Err(crate::storage::StorageError::NotFound(_)) => return Ok(()),
                Err(err) => return Err(err.into()),
            }
        }
    }

    /// Rebuild an index by scanning all documents
    pub(super) fn rebuild_index(
        &self,
        index_name: &str,
        keys: &Document,
        options: &IndexOptions,
    ) -> CollectionResult<()> {
        let index_table_name = format!("{}.idx_{}", self.collection_name, index_name);
        let mut index_cursor = self.session.open_cursor(&index_table_name)?;
        let mut data_cursor = self.cursor()?;

        if !Self::advance_index_cursor(&mut data_cursor)? {
            return Ok(());
        }

        let mut seen_keys: Option<std::collections::HashMap<Vec<u8>, Vec<Document>>> =
            if options.unique {
                Some(std::collections::HashMap::new())
            } else {
                None
            };

        let collation = options
            .collation
            .as_ref()
            .map(crate::collation::Collation::from_doc);
        loop {
            let doc_bytes = data_cursor.get_value_raw()?;
            let doc = deserialize_document(&doc_bytes)?;
            let id_str = extract_id_string(&doc)?;

            if let Some(ref pfe) = options.partial_filter_expression {
                if !pfe.is_empty() && !crate::query::eval_query(&doc, pfe).unwrap_or(false) {
                    if !Self::advance_index_cursor(&mut data_cursor)? {
                        break;
                    }
                    continue;
                }
            }

            if is_2dsphere_keys(keys) {
                #[cfg(target_arch = "wasm32")]
                {
                    if !Self::advance_index_cursor(&mut data_cursor)? {
                        break;
                    }
                    continue;
                }
                #[cfg(not(target_arch = "wasm32"))]
                {
                    let Some(combined_key) = twodsphere_index_key(&doc, keys) else {
                        if options.sparse {
                            if !Self::advance_index_cursor(&mut data_cursor)? {
                                break;
                            }
                            continue;
                        }
                        let field =
                            crate::index::twodsphere_field(keys).unwrap_or_else(|| "?".to_string());
                        return Err(CollectionError::Other(format!(
                            "2dsphere indexed field '{field}' must be a GeoJSON Point or [longitude, latitude] array"
                        )));
                    };
                    index_cursor.set_key_raw(&combined_key);
                    index_cursor.set_value_str(&id_str);
                    index_cursor.insert()?;
                    if !Self::advance_index_cursor(&mut data_cursor)? {
                        break;
                    }
                    continue;
                }
            }

            let index_key_bytes = extract_index_key_with_collation(&doc, keys, collation.as_ref());

            if let Some(ref mut seen) = seen_keys {
                let unique_key = Self::unique_rebuild_key(&doc, keys, collation.as_ref())?;
                let documents = seen.entry(unique_key).or_default();
                for existing in documents.iter() {
                    if !Self::index_values_equal(existing, &doc, keys, collation.as_ref())? {
                        continue;
                    }
                    let field_names: Vec<&str> = keys.keys().map(|s| s.as_str()).collect();
                    return Err(CollectionError::UniqueConstraintViolation(format!(
                        "Duplicate key for index on fields: {}",
                        field_names.join(", ")
                    )));
                }
                documents.push(doc.clone());
            }

            Self::insert_index_entry(&mut index_cursor, &index_key_bytes, &id_str)?;

            if !Self::advance_index_cursor(&mut data_cursor)? {
                break;
            }
        }

        Ok(())
    }

    /// Insert document into all indexes, dispatching by [`IndexType`].
    pub(super) fn insert_into_indexes(&self, doc: &Document) -> CollectionResult<()> {
        let indexes = self.list_indexes()?;
        let id_str = extract_id_string(doc)?;
        for index_spec in &indexes {
            self.insert_into_indexes_single(doc, &id_str, index_spec)?;
        }
        Ok(())
    }

    /// Insert document into a single index.
    fn insert_into_indexes_single(
        &self,
        doc: &Document,
        id_str: &str,
        index_spec: &IndexSpec,
    ) -> CollectionResult<()> {
        use crate::index::{resolve_index_type, IndexType};

        if let Some(ref pfe) = index_spec.options.partial_filter_expression {
            if !pfe.is_empty() && !crate::query::eval_query(doc, pfe).unwrap_or(false) {
                return Ok(());
            }
        }

        match resolve_index_type(&index_spec.keys, &index_spec.options) {
            IndexType::TwoDSphere => {
                #[cfg(target_arch = "wasm32")]
                {
                    return Ok(());
                }
                #[cfg(not(target_arch = "wasm32"))]
                {
                    let index_table_name =
                        format!("{}.idx_{}", self.collection_name, index_spec.name);
                    let mut index_cursor = self.session.open_cursor(&index_table_name)?;
                    let Some(combined_key) = twodsphere_index_key(doc, &index_spec.keys) else {
                        if index_spec.options.sparse {
                            return Ok(());
                        }
                        let field = crate::index::twodsphere_field(&index_spec.keys)
                            .unwrap_or_else(|| "?".to_string());
                        return Err(CollectionError::Other(format!(
                            "2dsphere indexed field '{field}' must be a GeoJSON Point or [longitude, latitude] array"
                        )));
                    };
                    index_cursor.set_key_raw(&combined_key);
                    index_cursor.set_value_str(id_str);
                    index_cursor.insert()?;
                }
            }
            IndexType::BTree => {
                let index_table_name = format!("{}.idx_{}", self.collection_name, index_spec.name);
                let mut index_cursor = self.session.open_cursor(&index_table_name)?;
                let collation = index_spec
                    .options
                    .collation
                    .as_ref()
                    .map(crate::collation::Collation::from_doc);
                let index_key_bytes =
                    extract_index_key_with_collation(doc, &index_spec.keys, collation.as_ref());

                if index_spec.options.unique
                    && Self::index_has_key(
                        &mut index_cursor,
                        &mut self.cursor()?,
                        &index_key_bytes,
                        doc,
                        &index_spec.keys,
                        collation.as_ref(),
                    )?
                {
                    let field_names: Vec<&str> =
                        index_spec.keys.keys().map(|s| s.as_str()).collect();
                    return Err(CollectionError::UniqueConstraintViolation(format!(
                        "Duplicate key for index '{}' on fields: {}",
                        index_spec.name,
                        field_names.join(", ")
                    )));
                }

                Self::insert_index_entry(&mut index_cursor, &index_key_bytes, id_str)?;
            }
            IndexType::Text => {
                let table = format!("{}.ftx_{}", self.collection_name, index_spec.name);
                let fields = crate::index::text_fields(&index_spec.keys);
                if let Ok(mut cursor) = self.session.open_cursor(&table) {
                    for field in &fields {
                        if let Some(bson::Bson::String(text)) = crate::paths::get_value(doc, field)
                        {
                            for token in crate::index::text_index::tokenize(text) {
                                let mut key = token.as_bytes().to_vec();
                                key.push(0xFE);
                                key.extend_from_slice(id_str.as_bytes());
                                cursor.set_key_raw(&key);
                                cursor.set_value_str(id_str);
                                let _ = cursor.insert();
                            }
                        }
                    }
                }
            }
            IndexType::VectorSearch => {}
            IndexType::Bitmap => {}
            IndexType::Prefix => {
                let prefix_length = index_spec
                    .options
                    .prefix_options
                    .as_ref()
                    .map(|p| p.prefix_length)
                    .unwrap_or(32);
                let table = format!("{}.pfx_{}", self.collection_name, index_spec.name);
                if let Ok(mut cursor) = self.session.open_cursor(&table) {
                    let full_key = extract_index_key(doc, &index_spec.keys);
                    let truncated =
                        crate::index::prefix_index::truncate_key(&full_key, prefix_length);
                    let mut combined = truncated;
                    combined.extend_from_slice(id_str.as_bytes());
                    cursor.set_key_raw(&combined);
                    cursor.set_value_str(id_str);
                    let _ = cursor.insert();
                }
            }
        }

        Ok(())
    }

    /// Remove document from all indexes, dispatching by [`IndexType`].
    pub(super) fn remove_from_indexes(&self, doc: &Document) -> CollectionResult<()> {
        let indexes = self.list_indexes()?;
        let id_str = extract_id_string(doc)?;
        for index_spec in &indexes {
            self.remove_from_indexes_single(doc, &id_str, index_spec)?;
        }
        Ok(())
    }

    /// Remove document from a single index.
    fn remove_from_indexes_single(
        &self,
        doc: &Document,
        id_str: &str,
        index_spec: &IndexSpec,
    ) -> CollectionResult<()> {
        use crate::index::{resolve_index_type, IndexType};

        match resolve_index_type(&index_spec.keys, &index_spec.options) {
            IndexType::TwoDSphere => {
                #[cfg(target_arch = "wasm32")]
                {
                    return Ok(());
                }
                #[cfg(not(target_arch = "wasm32"))]
                {
                    let Some(combined_key) = twodsphere_index_key(doc, &index_spec.keys) else {
                        return Ok(());
                    };
                    let table = format!("{}.idx_{}", self.collection_name, index_spec.name);
                    let mut cursor = self.session.open_cursor(&table)?;
                    cursor.set_key_raw(&combined_key);
                    if cursor.search().is_ok() {
                        cursor.remove()?;
                    }
                }
            }
            IndexType::BTree => {
                let table = format!("{}.idx_{}", self.collection_name, index_spec.name);
                let mut cursor = self.session.open_cursor(&table)?;
                let collation = index_spec
                    .options
                    .collation
                    .as_ref()
                    .map(crate::collation::Collation::from_doc);
                let index_key_bytes =
                    extract_index_key_with_collation(doc, &index_spec.keys, collation.as_ref());
                Self::remove_index_entry(&mut cursor, &index_key_bytes, id_str)?;
            }
            IndexType::Text => {
                let table = format!("{}.ftx_{}", self.collection_name, index_spec.name);
                let fields = crate::index::text_fields(&index_spec.keys);
                if let Ok(mut cursor) = self.session.open_cursor(&table) {
                    for field in &fields {
                        if let Some(bson::Bson::String(text)) = crate::paths::get_value(doc, field)
                        {
                            for token in crate::index::text_index::tokenize(text) {
                                let mut key = token.as_bytes().to_vec();
                                key.push(0xFE);
                                key.extend_from_slice(id_str.as_bytes());
                                cursor.set_key_raw(&key);
                                if cursor.search().is_ok() {
                                    let _ = cursor.remove();
                                }
                            }
                        }
                    }
                }
            }
            IndexType::VectorSearch => {}
            IndexType::Bitmap => {}
            IndexType::Prefix => {
                let prefix_length = index_spec
                    .options
                    .prefix_options
                    .as_ref()
                    .map(|p| p.prefix_length)
                    .unwrap_or(32);
                let table = format!("{}.pfx_{}", self.collection_name, index_spec.name);
                if let Ok(mut cursor) = self.session.open_cursor(&table) {
                    let full_key = extract_index_key(doc, &index_spec.keys);
                    let truncated =
                        crate::index::prefix_index::truncate_key(&full_key, prefix_length);
                    let mut combined = truncated;
                    combined.extend_from_slice(id_str.as_bytes());
                    cursor.set_key_raw(&combined);
                    if cursor.search().is_ok() {
                        let _ = cursor.remove();
                    }
                }
            }
        }

        Ok(())
    }

    /// Update document in all indexes, skipping any index whose key is unchanged.
    pub(super) fn update_in_indexes(
        &self,
        old_doc: &Document,
        new_doc: &Document,
    ) -> CollectionResult<()> {
        use crate::index::{extract_index_key_with_collation, resolve_index_type, IndexType};

        let indexes = self.list_indexes()?;
        let old_id_str = extract_id_string(old_doc)?;
        let new_id_str = extract_id_string(new_doc)?;

        for index_spec in &indexes {
            if resolve_index_type(&index_spec.keys, &index_spec.options) == IndexType::BTree {
                let collation = index_spec
                    .options
                    .collation
                    .as_ref()
                    .map(crate::collation::Collation::from_doc);
                let old_key =
                    extract_index_key_with_collation(old_doc, &index_spec.keys, collation.as_ref());
                let new_key =
                    extract_index_key_with_collation(new_doc, &index_spec.keys, collation.as_ref());
                if old_key == new_key
                    && old_id_str == new_id_str
                    && (!index_spec.options.unique
                        || Self::index_values_equal(
                            old_doc,
                            new_doc,
                            &index_spec.keys,
                            collation.as_ref(),
                        )?)
                {
                    continue;
                }
            }
            self.remove_from_indexes_single(old_doc, &old_id_str, index_spec)?;
            self.insert_into_indexes_single(new_doc, &new_id_str, index_spec)?;
        }
        Ok(())
    }
}
