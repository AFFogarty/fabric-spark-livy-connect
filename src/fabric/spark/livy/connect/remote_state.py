"""Bounded application-owned remote DataFrame identities; never a global cache."""

from dataclasses import dataclass
from types import MappingProxyType
from uuid import uuid4

from google.protobuf.message import Message
from pyspark.sql.connect.proto.common_pb2 import StorageLevel
from pyspark.sql.connect.proto.relations_pb2 import Relation

from .errors import FabricUnknownOutcomeError, UnsupportedOperationError


def validate_protocol(message: Message) -> None:
    known = type(message)()
    known.CopyFrom(message)
    known.DiscardUnknownFields()
    if known.SerializeToString(deterministic=True) != message.SerializeToString(deterministic=True):
        raise UnsupportedOperationError("Unknown fields in the remote-state protocol.")


def storage_tuple(level: StorageLevel) -> tuple[bool, bool, bool, bool, int]:
    validate_protocol(level)
    if (
        not 1 <= level.replication <= 3
        or not (level.use_disk or level.use_memory or level.use_off_heap)
        or (level.use_off_heap and (not level.use_memory or level.deserialized))
    ):
        raise UnsupportedOperationError("Unsupported or invalid storage level.")
    return (
        level.use_disk, level.use_memory, level.use_off_heap,
        level.deserialized, level.replication,
    )


def relation_key(relation: Relation) -> bytes:
    copied = Relation()
    copied.CopyFrom(relation)

    def clear(message: Message) -> None:
        if isinstance(message, Relation):
            plan_id = message.common.plan_id if message.common.HasField("plan_id") else None
            message.ClearField("common")
            if plan_id is not None:
                message.common.plan_id = plan_id
        for field, value in message.ListFields():
            if field.message_type is not None:
                if field.is_repeated:
                    for item in value:
                        if isinstance(item, Message):
                            clear(item)
                else:
                    clear(value)

    clear(copied)
    return copied.SerializeToString(deterministic=True)


@dataclass(frozen=True)
class RemoteObject:
    handle: str
    variable: str
    plan_key: bytes | None = None
    checkpoint: bool = False
    local_checkpoint: bool = False


class RemoteState:
    """Access is serialized by the bridge execution lock."""

    def __init__(self, maximum: int, max_bytes: int) -> None:
        self.maximum = maximum
        self.max_bytes = max_bytes
        self.objects: dict[str, RemoteObject] = {}
        self.pending: set[str] = set()
        self.created = 0

    def reserve(
        self, relation: Relation, *, checkpoint: bool = False, local: bool = False,
    ) -> RemoteObject:
        key = relation_key(relation)
        if (
            self.created >= self.maximum
            or len(key) + sum(
                len(o.plan_key or b"") for o in self.objects.values()
            ) > self.max_bytes
        ):
            raise UnsupportedOperationError("The owned remote-object registry limit was reached.")
        handle = str(uuid4())
        obj = RemoteObject(handle, "_fabric_owned_" + uuid4().hex,
                           None if checkpoint else key, checkpoint, local)
        self.objects[handle] = obj
        self.created += 1
        self.pending.add(handle)
        return obj

    def confirm(self, obj: RemoteObject) -> None:
        self.pending.discard(obj.handle)

    def find(self, relation: Relation) -> RemoteObject | None:
        obj: RemoteObject | None
        if relation.WhichOneof("rel_type") == "cached_remote_relation":
            handle = relation.cached_remote_relation.relation_id
            if handle not in self.objects:
                raise UnsupportedOperationError(
                    "Unknown, released, or foreign remote-object handle."
                )
            obj = self.objects[handle]
        else:
            key = relation_key(relation)
            obj = next((obj for obj in self.objects.values() if obj.plan_key == key), None)
        if obj is not None and obj.handle in self.pending:
            raise FabricUnknownOutcomeError(
                "The owned remote object has an unconfirmed outcome; close the session."
            )
        return obj

    @property
    def variables(self) -> MappingProxyType[str, str]:
        return MappingProxyType({key: obj.variable for key, obj in self.objects.items()})

    def resolve(self, relation: Relation) -> Relation:
        validate_protocol(relation)
        result = Relation()
        result.CopyFrom(relation)

        def visit(message: Message) -> None:
            if isinstance(message, Relation):
                obj = self.find(message)
                if obj is not None:
                    common = type(message.common)()
                    common.CopyFrom(message.common)
                    message.Clear()
                    message.common.CopyFrom(common)
                    message.cached_remote_relation.relation_id = obj.handle
                    return
            for field, value in message.ListFields():
                if field.message_type is not None:
                    if field.is_repeated:
                        for item in value:
                            if isinstance(item, Message):
                                visit(item)
                    else:
                        visit(value)

        visit(result)
        return result
