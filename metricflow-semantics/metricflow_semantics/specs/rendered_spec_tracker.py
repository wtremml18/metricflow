from __future__ import annotations

from typing import Sequence, Tuple

from metricflow_semantics.model.semantics.linkable_element_set_base import AnnotatedSpec
from metricflow_semantics.specs.group_by_metric_spec import GroupByMetricSpec
from metricflow_semantics.specs.time_dimension_spec import TimeDimensionSpec
from metricflow_semantics.specs.where_filter.metric_filter_group_by import MetricFilterTimeBinding


class RenderedSpecTracker:
    """Mutable object that is used to record the specs that were rendered in a where filter.

    This is useful for constructing a WhereFilterSpec as it includes a list of specs required by the filter.
    """

    def __init__(self) -> None:  # noqa: D107
        self._rendered_specs: list[AnnotatedSpec] = []
        self._metric_filter_time_bindings: list[MetricFilterTimeBinding] = []

    def record_rendered_spec(self, spec: AnnotatedSpec) -> None:
        """Records a spec that was rendered in a where filter and can be retrieved later through rendered_specs()."""
        self._rendered_specs.append(spec)

    def record_metric_filter_time_binding(
        self, group_by_metric_spec: GroupByMetricSpec, metric_time_spec: TimeDimensionSpec
    ) -> None:
        """Record how a metric filter should align metric_time when joining a metric subquery."""
        self._metric_filter_time_bindings.append(
            MetricFilterTimeBinding(group_by_metric_spec=group_by_metric_spec, metric_time_spec=metric_time_spec)
        )

    @property
    def rendered_specs(self) -> Sequence[AnnotatedSpec]:
        """Returns specs that were recorded by record_rendered_spec()."""
        return self._rendered_specs

    @property
    def metric_filter_time_bindings(self) -> Tuple[MetricFilterTimeBinding, ...]:
        """Return metric filter time alignment bindings recorded during filter rendering."""
        return tuple(self._metric_filter_time_bindings)
