"""Synthetic demo data generator and dashboard JSON exporter."""

from editorial_pipeline.demo.exporter import export_dashboard_data
from editorial_pipeline.demo.generator import SyntheticNewsroomSource

__all__ = ["SyntheticNewsroomSource", "export_dashboard_data"]
