import json
import logging
from dataclasses import MISSING, fields as dataclass_fields
from datetime import datetime, timezone, timedelta
from enum import Enum
from uuid import UUID
from typing import Any, Dict, Iterable, List, Optional, Type, Tuple
from bson import ObjectId
from rococo.data import MongoDBAdapter
from rococo.messaging import MessageAdapter
from rococo.repositories import BaseRepository
from rococo.models.versioned_model import BIG_6_FIELDS, BaseModel, VersionedModel, get_uuid_hex

# Set by the targeted writes themselves, so a caller cannot write them or leave them out of history
_MANAGED_FIELDS = frozenset(
    {"_id", "entity_id", "version", "previous_version", "latest", "changed_on", "changed_by_id"})


def _to_db_value(value: Any) -> Any:
    """Convert a top-level value the way save() stores it."""
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, Enum):
        return value.value
    return value


class MongoDbRepository(BaseRepository):
    """Generic MongoDB repository for BaseModel with audit and messaging."""

    def __init__(
        self,
        db_adapter: MongoDBAdapter,
        model: Type[BaseModel],
        message_adapter: MessageAdapter,
        queue_name: str,
        user_id: Optional[UUID] = None
    ):
        """
        Initializes a MongoDbRepository instance.

        Args:
            db_adapter (MongoDBAdapter): The database adapter for MongoDB operations.
            model (Type[VersionedModel]): The model class to be used in this repository.
            message_adapter (MessageAdapter): The message adapter for messaging operations.
            queue_name (str): The name of the message queue.
            user_id (Optional[UUID], optional): The user ID associated with operations. Defaults to None.
        """
        super().__init__(
            db_adapter,
            model,
            message_adapter,
            queue_name,
            user_id=user_id
        )
        self.adapter: MongoDBAdapter = db_adapter
        self.logger = logging.getLogger(
            f"{__name__}.{self.__class__.__name__}")
        if not logging.getLogger().hasHandlers():
            logging.basicConfig(
                level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')

    def _process_data_before_save(
        self,
        instance: BaseModel,
        extra_data: Dict[str, Any] = None
    ) -> Dict[str, Any]:
        """
        Prepares a BaseModel instance for saving by converting it into a data dictionary.

        This method prepares the instance for saving by updating its metadata with
        necessary information and converting it to a dictionary format suitable for
        MongoDB storage. It ensures that the `entity_id` is set as the MongoDB document
        `_id`.

        Args:
            instance (BaseModel): The instance of BaseModel to be processed.
            extra_data (Dict[str, Any], optional): Additional data to merge into the result
                (e.g., TTL fields for delete operations). Defaults to None.

        Returns:
            Dict[str, Any]: A dictionary representing the prepared data for MongoDB storage.
        """
        instance.prepare_for_save(changed_by_id=self.user_id)
        data = instance.as_dict(
            convert_datetime_to_iso_string=False,
            convert_uuids=True,
            export_properties=self.save_calculated_fields
        )

        data.pop("_id", None)

        # Only set latest flag for versioned models
        if self._is_versioned_model():
            data["latest"] = True

        # Apply any extra data (e.g., TTL fields for delete operations)
        if extra_data:
            data.update(extra_data)

        return data

    def get_one(
        self,
        collection_name: str,
        index: str,
        query: Dict[str, Any]
    ) -> Optional[BaseModel]:
        """
        Fetches a single record from a specified MongoDB collection based on the given query parameters and index.

        Args:
            collection_name (str): The name of the collection from which to fetch the record.
            index (str): The index to use for the query, providing a hint for optimization.
            query (Dict[str, Any]): A dictionary of query parameters to filter the records.

        Returns:
            Optional[VersionedModel]: An instance of the model if a matching record is found, otherwise None.
        """
        db_conditions = query.copy() if query else {}
        # Only add versioned model conditions for VersionedModel
        if self._is_versioned_model():
            if "latest" not in db_conditions:
                db_conditions["latest"] = True
            if "active" not in db_conditions:
                db_conditions["active"] = True

        data = self._execute_within_context(
            lambda: self.adapter.get_one(
                table=collection_name,
                conditions=db_conditions,
                hint=index
            )
        )

        if not data:
            return None

        return self.model.from_dict(data)

    def get_many(
        self,
        collection_name: str,
        index: str,
        query: Optional[Dict[str, Any]] = None,
        sort: Optional[List[Tuple[str, int]]] = None,
        limit: Optional[int] = None,
        offset: Optional[int] = None
    ) -> List[BaseModel]:
        """
        Retrieves a list of records from a specified MongoDB collection based on the given query parameters and index.

        Args:
            collection_name (str): The name of the collection from which to fetch the records.
            index (str): The index to use for the query, providing a hint for optimization.
            query (Optional[Dict[str, Any]], optional): A dictionary of query parameters to filter the records. Defaults to None.
            limit (Optional[int], optional): The maximum number of records to retrieve. If None, no limit is applied. Defaults to None.
            offset (Optional[int], optional): The number of records to skip before returning results. If None, no offset is applied. Defaults to None.

        Returns:
            List[VersionedModel]: A list of model instances, each representing a record from the collection.
        """
        db_conditions = query.copy() if query else {}
        # Only add versioned model conditions for VersionedModel
        if self._is_versioned_model():
            if "latest" not in db_conditions:
                db_conditions["latest"] = True
            if "active" not in db_conditions:
                db_conditions["active"] = True

        records_data = self._execute_within_context(
            lambda: self.adapter.get_many(
                table=collection_name,
                conditions=db_conditions,
                hint=index,
                sort=sort,
                limit=limit,
                offset=offset
            )
        )

        if not records_data:
            return []

        result = []
        for data in records_data:
            result.append(self.model.from_dict(data))
        return result

    def delete(
        self,
        instance: BaseModel,
        collection_name: str
    ) -> BaseModel:
        """
        Deletes a BaseModel instance from the database.
        For VersionedModel, sets its active flag to False (soft delete).
        For non-versioned models (BaseModel), performs a hard delete from the database.

        Args:
            instance (BaseModel): The BaseModel instance to delete.
            collection_name (str): The name of the MongoDB collection to delete from.

        Returns:
            BaseModel: The deleted BaseModel instance.
        """
        self.logger.info(
            f"Deleting entity_id={getattr(instance, 'entity_id', 'N/A')} from {collection_name}")

        if self._is_versioned_model():
            # Soft delete for versioned models: set active=False and call save()
            instance.active = False

            # Build TTL data if configured
            extra_data = None
            if self.ttl_field:
                extra_data = {
                    self.ttl_field: datetime.now(timezone.utc) + timedelta(minutes=self.ttl_minutes)
                }

            return self.save(instance, collection_name, extra_data=extra_data)
        else:
            # Hard delete for non-versioned models
            with self.adapter:
                self.adapter.hard_delete(collection_name, instance.entity_id)
            return instance

    def aggregate(
        self,
        collection_name: str,
        pipeline: List[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """
        Execute an aggregation pipeline and return raw results.

        This method executes a MongoDB aggregation pipeline on the specified collection
        and returns the unmodified results as a list of dictionaries. This is useful
        when you need raw aggregation results that may contain custom fields from
        $project stages or other transformations.

        Args:
            collection_name (str): The name of the collection to aggregate on.
            pipeline (List[Dict[str, Any]]): MongoDB aggregation pipeline stages.

        Returns:
            List[Dict[str, Any]]: Raw aggregation results.
        """

        return self._execute_within_context(
            lambda: self.adapter.aggregate(collection_name, pipeline)
        )

    def aggregate_objects(
        self,
        collection_name: str,
        pipeline: List[Dict[str, Any]]
    ) -> List[BaseModel]:
        """
        Execute an aggregation pipeline and return deserialized VersionedModel objects.

        This method is a wrapper around the aggregate method that deserializes the
        raw results into VersionedModel instances. Use this when your aggregation
        pipeline returns documents that can be converted to your model objects.

        Args:
            collection_name (str): The name of the collection to aggregate on.
            pipeline (List[Dict[str, Any]]): MongoDB aggregation pipeline stages.

        Returns:
            List[VersionedModel]: List of deserialized model instances.
        """
        raw_results = self.aggregate(collection_name, pipeline)

        if not raw_results:
            return []

        result = []
        for data in raw_results:
            result.append(self.model.from_dict(data))
        return result

    def create(
        self,
        instance: BaseModel,
        collection_name: str
    ) -> BaseModel:
        """
        Creates a new BaseModel instance in the database.

        This method is identical to :meth:`save`, except that it sets the `active` field to `True` 
        for VersionedModel before saving.

        :param instance: The BaseModel instance to save.
        :type instance: BaseModel
        :param collection_name: The name of the MongoDB collection to create in.
        :type collection_name: str
        :return: The saved BaseModel instance.
        :rtype: BaseModel
        """
        self.logger.info(
            f"Creating entity_id={getattr(instance, 'entity_id', 'N/A')} in {collection_name}")
        # Only set active for VersionedModel
        if self._is_versioned_model():
            instance.active = True
        return self.save(instance, collection_name)

    def create_many(
        self,
        instances: List[BaseModel],
        collection_name: str
    ) -> None:
        """
        Creates multiple BaseModel instances in the database.

        This method is identical to :meth:`create`, except that it takes a list of instances to create.

        :param instances: The list of BaseModel instances to create.
        :type instances: List[BaseModel]
        :param collection_name: The name of the MongoDB collection to insert into.
        :type collection_name: str
        """
        docs = []
        for instance in instances:
            instance.prepare_for_save(changed_by_id=self.user_id)
            # Only set active for VersionedModel
            if self._is_versioned_model():
                instance.active = True
            doc = instance.as_dict(
                convert_datetime_to_iso_string=True, convert_uuids=True)
            docs.append(doc)

        if docs:
            self.logger.info(
                f"Inserting {len(docs)} documents into {collection_name}")
            self._execute_within_context(
                lambda: self.adapter.insert_many(collection_name, docs)
            )

    # Targeted writes. save() writes the whole document, so it reverts whatever another writer changed
    # since the instance was read. These write only the named fields, and only while the record is live.

    def update_fields(
        self,
        entity_id: str,
        collection_name: str,
        fields: Dict[str, Any],
        exclude_from_history: Iterable[str] = ()
    ) -> Optional[BaseModel]:
        """
        Writes the given fields of a live record as a new version.

        `version`, `previous_version` and `changed_on` are stamped, and `changed_by_id` if the repository
        has a user. The previous version is kept as save() keeps it: a `latest: False` document in the
        collection and, if `use_audit_table` is set, a copy in `<collection_name>_audit`.

        The change is atomic and writes made at the same time each get their own history entry. History is
        written after the change: if that fails, the change stands and an error is logged.

        No model validation runs and no message is sent. MongoDB 4.2 or later is required.

        Args:
            entity_id (str): The record to update.
            collection_name (str): The name of the MongoDB collection.
            fields (Dict[str, Any]): Model field names and their new values. `active: False` soft deletes.
            exclude_from_history (Iterable[str], optional): Field names left out of the history documents.

        Returns:
            Optional[BaseModel]: The record after the update, or None (nothing written) if it is deleted
            or does not exist.
        """
        changes = self._writable(fields)
        if isinstance(exclude_from_history, str):
            raise TypeError("exclude_from_history must be a collection of field names, not a string")
        excluded = {self._stored_name(name) for name in exclude_from_history}
        if excluded & _MANAGED_FIELDS:
            raise ValueError(f"Cannot exclude from history: {sorted(excluded & _MANAGED_FIELDS)}")
        changes.update(version=get_uuid_hex(), **self._change_stamp())

        with self.adapter:
            previous = self.adapter.find_one_and_update(
                collection_name,
                self._live_record(entity_id),
                [
                    {"$set": {"previous_version": "$version"}},
                    # $literal: a value such as "$name" is data, not a field path
                    {"$set": {key: {"$literal": value} for key, value in changes.items()}},
                ]
            )
            if not previous:
                return None
            self._write_history(collection_name, previous, excluded)

        return self.model.from_dict(
            {**previous, **changes, "previous_version": previous.get("version")})

    def update_fields_if_unchanged(
        self,
        entity_id: str,
        collection_name: str,
        fields: Dict[str, Any],
        expected: Dict[str, Any]
    ) -> bool:
        """
        Compare-and-set: writes the given fields of a live record, only while the stored values still
        equal the expected ones. The write is in place: no new version and no history.

        `changed_on` is stamped, and `changed_by_id` if the repository has a user.

        Values are compared exactly, including the key order of nested documents. A field missing from
        the stored document equals None and the model's default for it, which is what an instance read
        from that document holds.

        Args:
            entity_id (str): The record to update.
            collection_name (str): The name of the MongoDB collection.
            fields (Dict[str, Any]): Model field names and their new values.
            expected (Dict[str, Any]): Field names and the values they must still hold.

        Returns:
            bool: False (nothing written) if a value changed, or the record is deleted or does not exist.
        """
        changes = {**self._writable(fields), **self._change_stamp()}
        if not expected:
            raise ValueError("expected must name at least one field")
        conditions = self._live_record(entity_id)
        conditions["$expr"] = {"$and": [
            self._still_equals(self._stored_name(name), _to_db_value(value))
            for name, value in expected.items()
        ]}

        return self._execute_within_context(
            lambda: self.adapter.update_one(collection_name, conditions, {"$set": changes})
        )

    def update_fields_in_place(
        self,
        entity_id: str,
        collection_name: str,
        fields: Dict[str, Any],
        pull: Optional[Dict[str, Any]] = None
    ) -> bool:
        """
        System write: writes the given fields of a live record in place, with no new version, no history
        and no user. `changed_on` and `changed_by_id` keep their values.

        Args:
            entity_id (str): The record to update.
            collection_name (str): The name of the MongoDB collection.
            fields (Dict[str, Any]): Model field names and their new values.
            pull (Optional[Dict[str, Any]], optional): List field names and the MongoDB `$pull` condition
                for the elements to remove from each. A field that does not hold a list is left alone.
                Each removal is a separate atomic write after `fields`.

        Returns:
            bool: False (nothing written) if the record is deleted or does not exist.
        """
        changes = self._writable(fields)
        removals = {self._stored_name(name): condition for name, condition in (pull or {}).items()}
        if removals.keys() & _MANAGED_FIELDS:
            raise ValueError(f"Cannot write fields: {sorted(removals.keys() & _MANAGED_FIELDS)}")

        with self.adapter:
            live = self._live_record(entity_id)
            if not self.adapter.update_one(collection_name, live, {"$set": changes}):
                return False
            for name, condition in removals.items():
                self.adapter.update_one(
                    collection_name,
                    {**live, name: {"$type": "array"}},
                    {"$pull": {name: condition}}
                )
        return True

    def _live_record(self, entity_id: str) -> Dict[str, Any]:
        return {"entity_id": entity_id, "latest": True, "active": True}

    def _stored_name(self, name: str) -> str:
        """
        Returns the document key of a field (its alias, if it has one). Unknown names are refused unless
        the model allows extra fields: a misspelt name would otherwise keep a secret in history.
        """
        if "." in name or name.startswith("$"):
            raise ValueError(f"Only top-level field names are supported, got '{name}'")
        for model_field in dataclass_fields(self.model):
            alias = None if model_field.name in BIG_6_FIELDS else model_field.metadata.get("alias")
            if model_field.name != "extra" and name in (model_field.name, alias):
                return alias or model_field.name
        is_stored_property = self.save_calculated_fields and isinstance(
            getattr(self.model, name, None), property)
        if (name in _MANAGED_FIELDS or name == self.ttl_field or is_stored_property
                or getattr(self.model, "allow_extra", False)):
            return name
        raise ValueError(f"{self.model.__name__} has no field '{name}'")

    def _writable(self, values: Dict[str, Any]) -> Dict[str, Any]:
        if not self._is_versioned_model():
            raise TypeError("Targeted writes are only supported for VersionedModel")
        if not values:
            raise ValueError("fields must name at least one field")
        stored = {self._stored_name(name): _to_db_value(value) for name, value in values.items()}
        if stored.keys() & _MANAGED_FIELDS:
            raise ValueError(f"Cannot write fields: {sorted(stored.keys() & _MANAGED_FIELDS)}")
        return stored

    def _still_equals(self, name: str, value: Any) -> Dict[str, Any]:
        # $expr, as a plain filter {name: value} also matches an array that contains the value
        equal = {"$eq": [f"${name}", {"$literal": value}]}
        if value is None or self._is_model_default(name, value):
            return {"$or": [equal, {"$eq": [{"$type": f"${name}"}, "missing"]}]}
        return equal

    def _is_model_default(self, name: str, value: Any) -> bool:
        for model_field in dataclass_fields(self.model):
            if name not in (model_field.name, model_field.metadata.get("alias")):
                continue
            if model_field.default is not MISSING:
                default = _to_db_value(model_field.default)
            elif model_field.default_factory is not MISSING:
                default = _to_db_value(model_field.default_factory())
            else:
                return False
            return type(default) is type(value) and default == value
        return False

    def _change_stamp(self) -> Dict[str, Any]:
        stamp = {"changed_on": datetime.now(timezone.utc)}
        if self.user_id:
            stamp["changed_by_id"] = _to_db_value(self.user_id)
        return stamp

    def _write_history(
        self,
        collection_name: str,
        previous: Dict[str, Any],
        excluded: set
    ) -> None:
        """Stores the replaced version in the shape save() leaves. Failures are logged, not raised."""
        history = {key: value for key, value in previous.items() if key not in excluded}
        # A new _id, shared by both copies as in save(). The live document keeps its own.
        history["_id"] = ObjectId()
        copies = [(collection_name, {**history, "latest": False})]
        if self.use_audit_table:
            copies.insert(0, (f"{collection_name}_audit", history))

        for target, document in copies:
            try:
                self.adapter.insert_one(target, document)
            except Exception as error:  # noqa: BLE001 - the update is made, so it did not fail
                # The error class only: a database error message can repeat the document
                self.logger.error(
                    "entity_id=%s was updated but its previous version was not recorded in %s: %s",
                    previous.get("entity_id"), target, type(error.__cause__ or error).__name__
                )

    def save(
        self,
        instance: BaseModel,
        collection_name: str,
        send_message: bool = False,
        extra_data: Dict[str, Any] = None
    ) -> BaseModel:
        """
        Saves a BaseModel instance to the database.

        Args:
            instance (BaseModel): The BaseModel instance to save.
            collection_name (str): The name of the MongoDB collection to save to.
            send_message (bool, optional): Whether to send a message to the message queue after saving. Defaults to False.
            extra_data (Dict[str, Any], optional): Additional data to merge into the save payload
                (e.g., TTL fields for delete operations). Defaults to None.

        Returns:
            BaseModel: The saved BaseModel instance.
        """
        # Prepare the data for saving
        payload = self._process_data_before_save(instance, extra_data=extra_data)
        
        # Use appropriate save method based on model type
        if self._is_versioned_model():
            # Determine if we should move to audit
            # Only move to audit if this is an update (not the first version) and audit is enabled
            move_to_audit = False
            if self.use_audit_table:
                previous_version = getattr(instance, 'previous_version', None)
                if previous_version and previous_version != get_uuid_hex(0):
                    move_to_audit = True
            
            saved = self._execute_within_context(
                lambda: self.adapter.save(collection_name, payload, move_to_audit=move_to_audit)
            )
        else:
            # For non-versioned models, use simple upsert
            saved = self._execute_within_context(
                lambda: self.adapter.upsert(collection_name, payload)
            )

        # Hydrate the returned fields onto our instance
        if saved:
            for k, v in saved.items():
                if hasattr(instance, k):
                    setattr(instance, k, v)

        # Send a message if requested
        if send_message:
            self.message_adapter.send_message(
                self.queue_name,
                json.dumps(instance.as_dict(
                    convert_datetime_to_iso_string=True))
            )

        return instance
