from __future__ import annotations

from dataclasses import dataclass
from typing import Optional, Sequence, Tuple

from dbt_semantic_interfaces.dataclass_serialization import SerializableDataclass
from dbt_semantic_interfaces.naming.keywords import METRIC_TIME_ELEMENT_NAME
from dbt_semantic_interfaces.references import EntityReference, GroupByItemReference

from metricflow_semantics.specs.group_by_metric_spec import GroupByMetricSpec
from metricflow_semantics.specs.time_dimension_spec import TimeDimensionSpec


class InvalidMetricFilterGroupByError(ValueError):
    """Raised when Metric(..., group_by=[...]) is invalid in a where filter."""


@dataclass(frozen=True)
class MetricFilterGroupBySpec(SerializableDataclass):
    """Normalized representation of metric-filter group-by inputs."""

    non_metric_time_group_by: GroupByItemReference
    metric_time_group_by: Optional[GroupByItemReference]

    @property
    def metric_subquery_entity_links(self) -> Tuple[EntityReference, ...]:
        """Entity path used inside the metric subquery."""
        group_by = self.non_metric_time_group_by
        return group_by.entity_links + (EntityReference(group_by.element_name),)

    @staticmethod
    def from_group_by_references(group_by_references: Sequence[GroupByItemReference]) -> MetricFilterGroupBySpec:
        """Normalize and validate the metric filter group-by arguments."""
        metric_time_group_bys = tuple(
            group_by_ref
            for group_by_ref in group_by_references
            if group_by_ref.element_name == METRIC_TIME_ELEMENT_NAME
        )
        non_metric_time_group_bys = tuple(
            group_by_ref
            for group_by_ref in group_by_references
            if group_by_ref.element_name != METRIC_TIME_ELEMENT_NAME
        )
        if len(metric_time_group_bys) > 1 or len(non_metric_time_group_bys) != 1:
            raise InvalidMetricFilterGroupByError(
                "Metric filters require exactly one non-metric_time group by item, with optional metric_time."
            )

        metric_time_group_by = metric_time_group_bys[0] if metric_time_group_bys else None
        if metric_time_group_by is not None and metric_time_group_by.time_granularity_name is None:
            raise InvalidMetricFilterGroupByError(
                "Metric filters require an explicit metric_time grain in group_by (e.g. metric_time__day)."
            )

        non_metric_time_group_by = non_metric_time_group_bys[0]
        if non_metric_time_group_by.time_granularity_name is not None:
            raise InvalidMetricFilterGroupByError(
                "Metric filters only support metric_time as a time dimension in group_by."
            )

        return MetricFilterGroupBySpec(
            non_metric_time_group_by=non_metric_time_group_by,
            metric_time_group_by=metric_time_group_by,
        )


@dataclass(frozen=True)
class MetricFilterTimeBinding(SerializableDataclass):
    """Mapping between a metric filter group-by metric and its metric_time grain."""

    group_by_metric_spec: GroupByMetricSpec
    metric_time_spec: TimeDimensionSpec
