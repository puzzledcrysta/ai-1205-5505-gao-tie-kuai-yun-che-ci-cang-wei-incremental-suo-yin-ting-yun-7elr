"""M5: Corridor parcel route search, stable softmax ranking, and batch-invariant evaluation."""

from .contracts import ParcelSearchQuery, ParcelSearchResult, RankedTrainCar, RouteEvalMetrics
from .service import ParcelRouteSearchService

__all__ = [
    "ParcelSearchQuery",
    "RankedTrainCar",
    "ParcelSearchResult",
    "RouteEvalMetrics",
    "ParcelRouteSearchService",
]
