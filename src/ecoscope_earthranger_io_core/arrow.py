import asyncio
from dataclasses import dataclass
from enum import Enum
from functools import cached_property
from io import BytesIO
from typing import AsyncIterable, Callable, cast

import geoarrow.pyarrow  # type: ignore[import-untyped]
import pyarrow as pa


# Schema versioning rule: additive, non-breaking changes to a published ``_V1``
# schema are PERMITTED -- appending a field, or appending a field to a struct it
# embeds. Removals, renames and type changes are NOT; those require a new ``_V2``
# constant. An added field only reaches a reader once the column exists in
# Iceberg, so ship the pipeline migration before the API release that picks it up.


OBSERVATIONS_SCHEMA__EARTHRANGER_FULL_V1 = pa.schema(
    [
        ("created_at", pa.string()),
        ("exclusion_flags", pa.string()),
        ("is_active", pa.string()),
        ("location", geoarrow.pyarrow.wkb()),
        ("manufacturer_id", pa.string()),
        ("recorded_at", pa.string()),
        ("subject_id", pa.string()),
        ("subject_name", pa.string()),
        ("subject_subtype_id", pa.string()),
        # Free-form per-subject JSON, as a string (EarthRanger declares no schema for
        # it). Holds `rgb` -- used for per-subject track colouring -- plus
        # `sex`/`region`/`country`/`species`, which are also promoted to the
        # `subject_<key>` columns below. Values:
        #     NULL   not requested
        #     '{}'   requested; the subject has no attributes
        #     JSON   requested; the subject's attributes
        ("subject_additional", pa.string()),
        ("das_tenant_id", pa.string()),
        ("domain", pa.string()),
        ("observation_id", pa.string()),
        ("source_id", pa.string()),
        # Keys the EarthRanger subject serializer copies from `additional` to the
        # subject's root. NULL when the key is missing, is JSON null, or the query
        # opts out via `include_subject_promoted_fields`.
        ("subject_sex", pa.string()),
        ("subject_region", pa.string()),
        ("subject_country", pa.string()),
        ("subject_species", pa.string()),
    ],
)
OBSERVATIONS_SCHEMA__ECOSCOPE_SLIM_V1 = pa.schema(
    [
        ("geometry", geoarrow.pyarrow.wkb().with_crs("EPSG:4326")),
        ("fixtime", pa.timestamp("ns", tz="UTC")),
        ("groupby_col", pa.string()),
        # Duplicates `groupby_col`. ecoscope strips the `extra__` prefix, giving
        # `subject__id` -- the name the EarthRanger API path uses.
        ("extra__subject__id", pa.string()),
        ("extra__subject__name", pa.string()),
        ("extra__subject__subject_subtype", pa.string()),
        # `subject_additional` (see OBSERVATIONS_SCHEMA__EARTHRANGER_FULL_V1). Always
        # present, but NULL unless the query sets `include_subject_additional`.
        # ecoscope strips the `extra__` prefix, giving `subject__additional` -- the
        # same name the EarthRanger API path uses.
        ("extra__subject__additional", pa.string()),
        ("extra__source", pa.string()),
        ("junk_status", pa.bool_()),
        # The promoted `subject_<key>` columns. ecoscope strips the `extra__` prefix,
        # giving `subject__sex` etc. -- the names the EarthRanger API path uses.
        ("extra__subject__sex", pa.string()),
        ("extra__subject__region", pa.string()),
        ("extra__subject__country", pa.string()),
        ("extra__subject__species", pa.string()),
    ]
)

OBSERVATIONS_WITH_PATROL_SCHEMA_SLIM_V1 = pa.schema(
    [
        ("geometry", geoarrow.pyarrow.wkb().with_crs("EPSG:4326")),
        ("fixtime", pa.timestamp("ns", tz="UTC")),
        # groupby_col carries the patrol id (one trajectory per patrol), matching
        # EarthRangerIO.get_patrol_observations. The leader subject is exposed via
        # patrol_subject (name) and extra__subject_id (id) rather than groupby_col.
        ("groupby_col", pa.string()),
        ("extra__subject_id", pa.string()),
        ("patrol_subject", pa.string()),
        ("extra__source", pa.string()),
        ("junk_status", pa.bool_()),
        ("patrol_id", pa.string()),
        ("patrol_title", pa.string()),
        ("patrol_serial_number", pa.int64()),
        ("patrol_status", pa.string()),
        ("patrol_type__value", pa.string()),  # Double underscore to match EarthRangerIO
        (
            "patrol_type__display",
            pa.string(),
        ),  # Double underscore to match EarthRangerIO
        ("patrol_start_time", pa.string()),
        ("patrol_end_time", pa.string()),
    ]
)

# =========================================================================
# Patrol Schemas
# =========================================================================

# A leg's team, resolved to names rather than a bare id. The reference may be null
# or dangling, so an unresolvable team must yield a null struct, never a dropped leg.
PATROL_TEAM_STRUCT_V1 = pa.struct(
    [
        ("id", pa.string()),
        ("value", pa.string()),
        ("display", pa.string()),
        ("ordernum", pa.int64()),
        ("is_active", pa.bool_()),
    ]
)

# A subject on a leg's members or assets roster, resolved for the same reason as
# PATROL_TEAM_STRUCT_V1. Roster order carries meaning but is not a field here:
# an Arrow list is ordered, so the API's ordering reaches the consumer intact.
PATROL_SEGMENT_SUBJECT_STRUCT_V1 = pa.struct(
    [
        ("id", pa.string()),
        ("name", pa.string()),
        # Carried because members and assets are split by subject type, so a
        # consumer cannot interpret either roster without it.
        ("subject_type", pa.string()),
        ("subject_subtype", pa.string()),
        ("subject_subtype_display", pa.string()),
        ("is_active", pa.bool_()),
    ]
)

# Struct type for patrol segments (used in nested schema).
#
# The trailing six are a leg's capture fields, appended rather than interleaved so
# existing readers are undisturbed. They are null for a tenant without the feature
# and for rows predating the columns; that is a normal state, not an error.
PATROL_SEGMENT_STRUCT_V1 = pa.struct(
    [
        ("id", pa.string()),
        ("patrol_type", pa.string()),
        ("patrol_type_display", pa.string()),
        ("leader_id", pa.string()),
        ("time_range_start", pa.string()),
        ("time_range_end", pa.string()),
        ("scheduled_start", pa.string()),
        ("scheduled_end", pa.string()),
        ("start_location", pa.string()),
        ("end_location", pa.string()),
        # JSON text; the API swaps in a typed struct on request, as with
        # ``event_details``. NULL means not captured, '{}' means captured-empty.
        # One schema per tenant shapes this, so it can always be typed.
        ("segment_details", pa.string()),
        # As above, but shaped by each leg's own patrol type -- so a query
        # spanning several types cannot be typed and stays JSON text.
        ("type_details", pa.string()),
        # An empty roster is ``[]``; NULL means not captured.
        ("team", PATROL_TEAM_STRUCT_V1),
        ("members", pa.list_(PATROL_SEGMENT_SUBJECT_STRUCT_V1)),
        ("assets", pa.list_(PATROL_SEGMENT_SUBJECT_STRUCT_V1)),
        # Marks the leg as a pause rather than active patrolling; excluded by
        # default (see PatrolsQuery.include_pauses). TREAT NULL AS NOT-A-PAUSE:
        # it is null until backfilled, so ``= false`` drops every historical leg.
        ("is_pause", pa.bool_()),
    ]
)

# Nested schema: one row per patrol with patrol_segments as list of structs
PATROLS_NESTED_SCHEMA_V1 = pa.schema(
    [  # type: ignore[arg-type]
        ("id", pa.string()),
        ("serial_number", pa.int64()),
        ("priority", pa.int64()),
        ("state", pa.string()),
        ("title", pa.string()),
        ("objective", pa.string()),
        ("created_at", pa.string()),
        ("updated_at", pa.string()),
        ("patrol_segments", pa.list_(PATROL_SEGMENT_STRUCT_V1)),
    ]
)

# Flat schema: one row per patrol-segment combination
PATROLS_FLAT_SCHEMA_V1 = pa.schema(
    [  # type: ignore[arg-type]
        ("id", pa.string()),
        ("serial_number", pa.int64()),
        ("priority", pa.int64()),
        ("state", pa.string()),
        ("title", pa.string()),
        ("objective", pa.string()),
        ("created_at", pa.string()),
        ("updated_at", pa.string()),
        ("segment_id", pa.string()),
        ("patrol_type", pa.string()),
        ("patrol_type_display", pa.string()),
        ("leader_id", pa.string()),
        ("time_range_start", pa.string()),
        ("time_range_end", pa.string()),
        ("scheduled_start", pa.string()),
        ("scheduled_end", pa.string()),
        ("start_location", pa.string()),
        ("end_location", pa.string()),
        # Capture fields; see PATROL_SEGMENT_STRUCT_V1 for their semantics.
        ("segment_details", pa.string()),
        ("type_details", pa.string()),
        ("team", PATROL_TEAM_STRUCT_V1),
        ("members", pa.list_(PATROL_SEGMENT_SUBJECT_STRUCT_V1)),
        ("assets", pa.list_(PATROL_SEGMENT_SUBJECT_STRUCT_V1)),
        ("is_pause", pa.bool_()),
    ]
)

# Patrol-only schema: no segment columns
PATROLS_ONLY_SCHEMA_V1 = pa.schema(
    [  # type: ignore[arg-type]
        ("id", pa.string()),
        ("serial_number", pa.int64()),
        ("priority", pa.int64()),
        ("state", pa.string()),
        ("title", pa.string()),
        ("objective", pa.string()),
        ("created_at", pa.string()),
        ("updated_at", pa.string()),
    ]
)


# =========================================================================
# Event Schemas
# =========================================================================

# reported_by: the event reporter, normalized server-side to a uniform shape
# whether it points at a subject or a user. ``type`` is the discriminator
# ("subject" | "user" | ... | null) and ``name`` is resolved per type (subject
# name / user display-name / null for source|community); ``id`` is the reporter
# id. A single struct covers every reporter kind because the polymorphism lives
# in the values, not the shape -- the subject/user branch is collapsed before
# serialization, so there is no per-type field divergence and no union needed.
REPORTED_BY_STRUCT_V1 = pa.struct(
    [
        ("id", pa.string()),
        ("name", pa.string()),
        ("type", pa.string()),
    ]
)

# Flat events schema (one row per event). The root-level timestamps
# (event_time/end_time/created_at/updated_at) are typed Arrow
# ``timestamp[ns, UTC]``, matching the observations ecoscope-facing default
# (``fixtime``) -- they're DB-typed end-to-end (PG timestamp -> Debezium ->
# Iceberg TimestampType), so typing is lossless and never invalid. (This is
# distinct from ``event_details`` datetimes, which live in free-form JSON and
# stay opt-in/best-effort.) ``event_details`` is a JSON string here; in typed
# mode the API swaps in a struct derived from the event type's JSON-Schema via a
# pre_cast (the flat schema is unaffected). ``reported_by`` is a typed
# ``{id, name, type}`` struct (see REPORTED_BY_STRUCT_V1). ``geometry`` is the
# EventGeometry polygon when present else the Point from the event location.
EVENTS_SCHEMA_V1 = pa.schema(
    [  # type: ignore[arg-type]
        ("id", pa.string()),
        ("serial_number", pa.int64()),
        ("event_type_id", pa.string()),
        ("event_type_value", pa.string()),
        ("event_category_value", pa.string()),
        ("title", pa.string()),
        ("state", pa.string()),
        ("priority", pa.int64()),
        ("event_time", pa.timestamp("ns", tz="UTC")),
        ("end_time", pa.timestamp("ns", tz="UTC")),
        ("created_at", pa.timestamp("ns", tz="UTC")),
        ("updated_at", pa.timestamp("ns", tz="UTC")),
        ("is_collection", pa.bool_()),
        ("geometry", geoarrow.pyarrow.wkb().with_crs("EPSG:4326")),
        ("reported_by", REPORTED_BY_STRUCT_V1),
        ("event_details", pa.string()),
        ("das_tenant_id", pa.string()),
    ]
)

# Struct type for events nested inside a patrol (patrols include_events).
# ``geometry`` is plain WKB ``binary`` (not the geoarrow extension used by the
# flat EVENTS_SCHEMA_V1): an extension type cannot be built inside a
# list<struct<...>> via pyarrow's from_pylist (the nesting path), and the bytes
# are the same WKB the consumer reads either way.
PATROL_EVENT_STRUCT_V1 = pa.struct(
    [
        ("id", pa.string()),
        ("serial_number", pa.int64()),
        ("event_type", pa.string()),
        ("event_time", pa.timestamp("ns", tz="UTC")),
        ("priority", pa.int64()),
        ("title", pa.string()),
        ("state", pa.string()),
        ("updated_at", pa.string()),
        ("created_at", pa.string()),
        ("geometry", pa.binary()),
        ("is_collection", pa.bool_()),
        ("event_details", pa.string()),
    ]
)

# Patrol-segment struct carrying its events. This is the segment struct used by
# the with-events schema only: it is PATROL_SEGMENT_STRUCT_V1's fields plus the
# resolved segment ``leader_name`` (from a subjects join on ``leader_id``) and a
# trailing ``events`` list. PATROL_SEGMENT_STRUCT_V1 itself is left untouched, so
# the lean/flat patrols schemas do not require the leader-name resolution.
PATROL_SEGMENT_WITH_EVENTS_STRUCT_V1 = pa.struct(
    list(PATROL_SEGMENT_STRUCT_V1)
    + [
        pa.field("leader_name", pa.string()),
        pa.field("events", pa.list_(PATROL_EVENT_STRUCT_V1)),
    ]
)

# Nested patrols schema WITH events — selected only when include_events=true.
# This is a SEPARATE schema because its segments carry a different struct, not
# because published schemas are frozen -- appending to one is permitted (see the
# versioning rule at the top of this module). It has the same top-level columns
# as PATROLS_NESTED_SCHEMA_V1, but each patrol segment carries its own events
# (events are nested under ``patrol_segments[].events[]``, not at the top level).
PATROLS_WITH_EVENTS_NESTED_SCHEMA_V1 = pa.schema(
    [  # type: ignore[arg-type]
        ("id", pa.string()),
        ("serial_number", pa.int64()),
        ("priority", pa.int64()),
        ("state", pa.string()),
        ("title", pa.string()),
        ("objective", pa.string()),
        ("created_at", pa.string()),
        ("updated_at", pa.string()),
        ("patrol_segments", pa.list_(PATROL_SEGMENT_WITH_EVENTS_STRUCT_V1)),
    ]
)

# Flat one-row-per-event schema produced by the client by flattening the nested.
# Exact only when details are served as JSON text (``raw_details=True``); in
# typed mode each detail struct's fields replace it as ``segment__`` /
# ``type__`` columns, so the column set follows the tenant's schema documents.
# The rest of the schema is unaffected either way.
# PATROLS_WITH_EVENTS_NESTED_SCHEMA_V1 (events extracted from each segment, with
# their patrol/segment context attached). The event fields mirror
# PATROL_EVENT_STRUCT_V1, except ``geometry`` is the geoarrow WKB extension here
# (a top-level column can carry it, unlike a list<struct> field).
PATROL_EVENTS_FLAT_SCHEMA_V1 = pa.schema(
    [  # type: ignore[arg-type]
        ("id", pa.string()),
        ("serial_number", pa.int64()),
        ("event_type", pa.string()),
        ("event_time", pa.timestamp("ns", tz="UTC")),
        ("priority", pa.int64()),
        ("title", pa.string()),
        ("state", pa.string()),
        ("updated_at", pa.string()),
        ("created_at", pa.string()),
        ("geometry", geoarrow.pyarrow.wkb().with_crs("EPSG:4326")),
        ("is_collection", pa.bool_()),
        ("event_details", pa.string()),
        ("patrol_id", pa.string()),
        ("patrol_serial_number", pa.int64()),
        ("patrol_segment_id", pa.string()),
        ("patrol_type", pa.string()),
        ("patrol_start_time", pa.string()),
        # Capture fields; see PATROL_SEGMENT_STRUCT_V1 for their semantics.
        ("segment_details", pa.string()),
        ("type_details", pa.string()),
        ("team", PATROL_TEAM_STRUCT_V1),
        ("members", pa.list_(PATROL_SEGMENT_SUBJECT_STRUCT_V1)),
        ("assets", pa.list_(PATROL_SEGMENT_SUBJECT_STRUCT_V1)),
        ("is_pause", pa.bool_()),
    ]
)

# Listing schema for the warehouse ``GET /event_types`` endpoint — the ecoscope
# ``get_event_types`` contract (display-name resolution).
EVENT_TYPES_SCHEMA_V1 = pa.schema(
    [  # type: ignore[arg-type]
        ("id", pa.string()),
        ("value", pa.string()),
        ("display", pa.string()),
        ("category_value", pa.string()),
        ("category_display", pa.string()),
        ("is_active", pa.bool_()),
        ("is_collection", pa.bool_()),
    ]
)


# Listing schema for ``GET /patrol_types`` — the patrol counterpart of
# EVENT_TYPES_SCHEMA_V1, for display-name resolution. It carries no schema
# document: that is per-type and served separately, and widening every listing
# row with it would burden readers that never asked for it.
PATROL_TYPES_SCHEMA_V1 = pa.schema(
    [  # type: ignore[arg-type]
        ("id", pa.string()),
        ("value", pa.string()),
        ("display", pa.string()),
        ("ordernum", pa.int64()),
        ("is_active", pa.bool_()),
    ]
)


# =========================================================================
# Subject type Schemas
# =========================================================================

# Sub-type listing row. ``subject_type`` is the parent type's value, as das
# returns it; ``subject_type_display`` saves a second listing call to resolve it.
# ``movement_type`` is ``mobile`` or ``stationary``; the warehouse derives it
# from the parent type when das has not set it yet. ``auto_update`` is das's
# setting for generating the sub-type schema from observations; the warehouse
# returns false until backfilled. ``icon_id`` is das's icon id (e.g. ``rhino``);
# the warehouse returns ``pin``, das's default, until backfilled.
SUBJECT_SUBTYPE_STRUCT_V1 = pa.struct(
    [  # type: ignore[arg-type]
        ("id", pa.string()),
        ("value", pa.string()),
        ("display", pa.string()),
        ("subject_type", pa.string()),
        ("subject_type_display", pa.string()),
        ("ordernum", pa.float64()),
        ("is_active", pa.bool_()),
        ("has_subjects_assigned", pa.bool_()),
        ("movement_type", pa.string()),
        ("auto_update", pa.bool_()),
        ("icon_id", pa.string()),
    ]
)

# Listing schema for ``/subject_subtypes`` -- the same fields as the struct, one
# row per sub-type.
SUBJECT_SUBTYPES_SCHEMA_V1 = pa.schema(list(SUBJECT_SUBTYPE_STRUCT_V1))

# Listing schema for ``/subject_types``. ``ordernum`` is float64, not int64 as
# in PATROL_TYPES_SCHEMA_V1, because subject type ranks can be fractional.
SUBJECT_TYPES_SCHEMA_V1 = pa.schema(
    [  # type: ignore[arg-type]
        ("id", pa.string()),
        ("value", pa.string()),
        ("display", pa.string()),
        ("ordernum", pa.float64()),
        ("is_active", pa.bool_()),
    ]
)

# ``/subject_types`` with ``include_subtypes``: each type carries its sub-types.
SUBJECT_TYPES_WITH_SUBTYPES_SCHEMA_V1 = pa.schema(
    [
        *SUBJECT_TYPES_SCHEMA_V1,
        pa.field("subtypes", pa.list_(SUBJECT_SUBTYPE_STRUCT_V1)),
    ]
)


def _observations_pre_cast(earthranger_rb: pa.RecordBatch) -> pa.RecordBatch:
    """Convert an EarthRanger RecordBatch to an Ecoscope RecordBatch."""

    junk_status = pa.array([False] * earthranger_rb.num_rows, type=pa.bool_())
    # Placed after `source_id`, not appended: the promoted subject columns follow
    # `junk_status` in the target schema, and the cast below is positional.
    add_junk_status = earthranger_rb.add_column(
        earthranger_rb.schema.get_field_index("source_id") + 1,
        "junk_status",
        junk_status,
    )
    renamed = add_junk_status.rename_columns(
        {
            "location": "geometry",
            "subject_id": "groupby_col",
            "recorded_at": "fixtime",
            "source_id": "extra__source",
            "subject_name": "extra__subject__name",
            "subject_subtype_id": "extra__subject__subject_subtype",
            "subject_additional": "extra__subject__additional",
            "subject_sex": "extra__subject__sex",
            "subject_region": "extra__subject__region",
            "subject_country": "extra__subject__country",
            "subject_species": "extra__subject__species",
        }
    )
    # `subject_id` feeds both `groupby_col` (renamed above) and `extra__subject__id`.
    # Inserted at the target schema's index: `RecordBatch.cast` requires field names
    # to match positionally, so a misplaced insert raises rather than mis-maps.
    extra_subject_id_idx = OBSERVATIONS_SCHEMA__ECOSCOPE_SLIM_V1.get_field_index(
        "extra__subject__id"
    )
    renamed = renamed.add_column(
        extra_subject_id_idx, "extra__subject__id", renamed.column("groupby_col")
    )
    # NOTE: workaround for missing +00:00 timezone offset in EarthRanger data, can be removed
    # once EarthRanger data is fixed to include timezone offsets.
    fixtime_idx = renamed.schema.get_field_index("fixtime")
    fixtime_naive = cast(list[str], renamed.column("fixtime").to_pylist())
    fixtime_utc = [t + "+00:00" for t in fixtime_naive]
    return renamed.drop_columns("fixtime").add_column(
        fixtime_idx, "fixtime", fixtime_utc
    )


class SchemaChoices(str, Enum):
    EARTHRANGER_FULL_V1 = "EARTHRANGER_FULL_V1"
    ECOSCOPE_SLIM_V1 = "ECOSCOPE_SLIM_V1"
    EVENTS_FLAT_V1 = "EVENTS_FLAT_V1"
    PATROLS_WITH_EVENTS_NESTED_V1 = "PATROLS_WITH_EVENTS_NESTED_V1"


def _subset_schema(schema: pa.Schema, fields: list[str]) -> pa.Schema:
    """Return a new schema with only specified subset of fields retained."""
    return pa.schema([field for field in schema if field.name in fields])


@dataclass(frozen=True)
class TransformSpec:
    persisted_schema: pa.Schema  # the "on disk" representation
    target_schema: pa.Schema | None = (
        None  # a different schema to convert to, if desired
    )
    required_columns: list[str] | None = (
        None  # columns from the "on disk" repr that are required to realize this transformation
    )
    pre_cast_fn: Callable[[pa.RecordBatch], pa.RecordBatch] | None = None
    post_cast_fn: Callable[[pa.RecordBatch], pa.RecordBatch] | None = None

    @cached_property
    def pre_transform_schema(self) -> pa.Schema:
        """Return the schema to use before any transformation."""
        if self.required_columns:
            return _subset_schema(self.persisted_schema, self.required_columns)
        return self.persisted_schema

    def transform(self, input_rb: pa.RecordBatch) -> pa.RecordBatch:
        """Transform an input RecordBatch to a RecordBatch with the target schema."""
        _rb = input_rb.cast(self.pre_transform_schema)
        if self.pre_cast_fn:
            _rb = self.pre_cast_fn(_rb)
        if self.target_schema:
            _rb = _rb.cast(self.target_schema)
        if self.post_cast_fn:
            _rb = self.post_cast_fn(_rb)
        return _rb

    @property
    def stream_schema(self) -> pa.Schema:
        """The schema of the stream that will be returned by the transformation."""
        return self.target_schema or self.persisted_schema

    async def generate_bytes(
        self,
        async_batch_generator: AsyncIterable[pa.RecordBatch],
    ) -> AsyncIterable[bytes]:
        sink = BytesIO()
        writer = pa.ipc.new_stream(sink, self.stream_schema)
        try:
            async for batch in async_batch_generator:
                if self.target_schema:
                    batch = self.transform(batch)
                sink.seek(0)
                sink.truncate(0)
                await asyncio.to_thread(writer.write_batch, batch)
                sink.seek(0)
                yield sink.getvalue()
        finally:
            await asyncio.to_thread(writer.close)


TRANSFORMS: dict[SchemaChoices, TransformSpec] = {
    SchemaChoices.EARTHRANGER_FULL_V1: TransformSpec(
        persisted_schema=OBSERVATIONS_SCHEMA__EARTHRANGER_FULL_V1
    ),
    SchemaChoices.ECOSCOPE_SLIM_V1: TransformSpec(
        persisted_schema=OBSERVATIONS_SCHEMA__EARTHRANGER_FULL_V1,
        required_columns=[
            "location",
            "recorded_at",
            "subject_id",
            "source_id",
            "subject_name",
            "subject_subtype_id",
            "subject_additional",
            "subject_sex",
            "subject_region",
            "subject_country",
            "subject_species",
        ],
        target_schema=OBSERVATIONS_SCHEMA__ECOSCOPE_SLIM_V1,
        pre_cast_fn=_observations_pre_cast,
    ),
    # Passthrough specs: the events flat schema and the patrols-with-events
    # nested schema stream as-is. The typed ``event_details`` struct (and its
    # datetime-typed variant) is swapped in dynamically by the API at request
    # time from the event type's JSON-Schema, not via a static target_schema.
    SchemaChoices.EVENTS_FLAT_V1: TransformSpec(
        persisted_schema=EVENTS_SCHEMA_V1,
    ),
    SchemaChoices.PATROLS_WITH_EVENTS_NESTED_V1: TransformSpec(
        persisted_schema=PATROLS_WITH_EVENTS_NESTED_SCHEMA_V1,
    ),
}


# The prefix each detail column's fields take when a typed struct is flattened
# to top-level columns. Fixed by the das contract. The warehouse API flattens
# the same columns for its CSV/JSON renderings and currently declares its own
# copy of this mapping (app/routers/patrols.py); the two must stay in step
# until it imports this one.
DETAIL_FLATTEN_PREFIXES = {
    "segment_details": "segment__",
    "type_details": "type__",
}


def detail_expands_to_columns(details_type: pa.DataType | None) -> bool:
    """Whether a detail column arrived typed and carries fields to expand.

    An empty struct is deliberately not expanded: it would discard the column
    without replacing it, making the flat column set a function of tenant
    configuration. The API declines to type an empty struct for the same
    reason, so this is a guard against a server that ever stops doing so.
    """
    return (
        details_type is not None
        and pa.types.is_struct(details_type)
        and len(details_type) > 0
    )


def patrol_events_flat_schema(
    *,
    segment_details_type: pa.DataType | None = None,
    type_details_type: pa.DataType | None = None,
) -> pa.Schema:
    """Build the flat patrol-events schema for a given pair of detail types.

    ``segment_details`` and ``type_details`` arrive either as JSON text or, in
    typed mode, as structs shaped by the tenant's schema documents. A struct
    cannot be carried under its original name without the flattened row losing
    the per-field typing that made it worth asking for, so each of its fields
    becomes a top-level column prefixed ``segment__`` / ``type__`` -- the
    prefix convention fixed by the das contract.

    Passing string (or nothing) for both yields PATROL_EVENTS_FLAT_SCHEMA_V1
    unchanged.

    Raises:
        ValueError: If expanding a detail field would collide with a column
            already in the schema. das permits arbitrary property names, and
            Arrow permits duplicate field names, so an unguarded collision
            would bind values to the wrong column rather than fail.
    """
    expansions = {
        "segment_details": segment_details_type,
        "type_details": type_details_type,
    }
    fields: list[pa.Field] = []
    taken = {
        field.name
        for field in PATROL_EVENTS_FLAT_SCHEMA_V1
        if not detail_expands_to_columns(expansions.get(field.name))
    }
    for field in PATROL_EVENTS_FLAT_SCHEMA_V1:
        details_type = expansions.get(field.name)
        if not detail_expands_to_columns(details_type):
            fields.append(field)
            continue
        prefix = DETAIL_FLATTEN_PREFIXES[field.name]
        for child in details_type:  # type: ignore[union-attr]
            name = f"{prefix}{child.name}"
            if name in taken:
                raise ValueError(
                    f"Flattening {field.name!r} field {child.name!r} would "
                    f"collide with the existing column {name!r}."
                )
            taken.add(name)
            fields.append(pa.field(name, child.type))
    return pa.schema(fields)
