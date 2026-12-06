"""Stable softmax scoring, batch-invariant route ranking, and safe IR metrics."""

from __future__ import annotations

import math

from rail_parcel_index.core import RailPolicyConfig
from rail_parcel_index.parcel_route_search.contracts import (
    ParcelSearchQuery,
    RankedTrainCar,
    RouteEvalMetrics,
)
from rail_parcel_index.station_dual_index.contracts import CarPosting


def stable_softmax(logits: list[float], temperature: float = 1.0) -> list[float]:
    """Max-shifted softmax immune to float64 overflow/underflow on extreme logits."""
    if not logits:
        return []
    temp = max(temperature, 1e-6)
    scaled = [x / temp for x in logits]
    peak = max(scaled)
    exps = [math.exp(max(x - peak, -745.0)) for x in scaled]
    denom = sum(exps)
    if denom <= 0.0 or not math.isfinite(denom):
        uniform = 1.0 / len(logits)
        return [uniform] * len(logits)
    return [val / denom for val in exps]


def compute_car_logit(
    posting: CarPosting,
    query: ParcelSearchQuery,
    weights: dict[str, float],
) -> float:
    """Per-item independent utility logit guaranteeing batch=1 vs batch=N invariance."""
    spare_ratio = min(1.0, max(0.0, (posting.spare_kg - query.min_kg) / max(posting.max_kg, 1.0)))
    transit_hours = max(0.25, (posting.arrive_ts - posting.depart_ts) / 3600.0)
    speed_score = 1.0 / (1.0 + 0.15 * transit_hours)
    cutoff_margin_hours = max(0.0, (posting.cutoff_ts - query.request_ts) / 3600.0)
    cutoff_score = cutoff_margin_hours / (1.0 + cutoff_margin_hours)

    w_spare = float(weights.get("spare_weight_ratio", 0.42))
    w_speed = float(weights.get("transit_speed_score", 0.33))
    w_margin = float(weights.get("cutoff_margin_score", 0.25))
    raw_score = 10.0 * (w_spare * spare_ratio + w_speed * speed_score + w_margin * cutoff_score)
    if posting.temp_controlled and query.require_temp_control:
        raw_score += 1.2
    return round(raw_score, 8)


def rank_candidate_postings(
    postings: list[CarPosting],
    query: ParcelSearchQuery,
    policy: RailPolicyConfig,
    logit_bias: float = 0.0,
) -> list[RankedTrainCar]:
    if not postings:
        return []
    scored = []
    for posting in postings:
        logit = compute_car_logit(posting, query, policy.scoring_weights) + logit_bias
        scored.append((posting, logit))
    scored.sort(key=lambda pair: (-pair[1], pair[0].depart_ts, pair[0].car_key))
    probs = stable_softmax([pair[1] for pair in scored], temperature=policy.softmax_temperature)
    ranked: list[RankedTrainCar] = []
    for idx, ((posting, logit), prob) in enumerate(zip(scored, probs), start=1):
        ranked.append(
            RankedTrainCar(
                car_key=posting.car_key,
                train_no=posting.train_no,
                spare_kg=posting.spare_kg,
                depart_ts=posting.depart_ts,
                arrive_ts=posting.arrive_ts,
                cutoff_ts=posting.cutoff_ts,
                raw_logit=logit,
                probability=round(prob, 8),
                rank=idx,
            )
        )
    return ranked


def evaluate_route_metrics(
    results: list[tuple[list[RankedTrainCar], tuple[str, ...]]],
    k: int = 5,
) -> RouteEvalMetrics:
    """Compute NDCG@K and MRR with explicit zero-hit and empty-label guards."""
    if not results:
        return RouteEvalMetrics(
            ndcg_at_k=0.0,
            mrr=0.0,
            status_code="NO_QUERIES",
            empty_query_count=0,
            evaluated_count=0,
        )
    ndcg_total = 0.0
    mrr_total = 0.0
    valid_queries = 0
    empty_queries = 0
    for ranked, relevant in results:
        rel_set = set(relevant)
        if not ranked or not rel_set:
            empty_queries += 1
            continue
        valid_queries += 1
        top_k = ranked[:k]
        dcg = 0.0
        rr = 0.0
        for idx, item in enumerate(top_k, start=1):
            if item.car_key in rel_set:
                dcg += 1.0 / math.log2(idx + 1.0)
                if rr == 0.0:
                    rr = 1.0 / idx
        ideal_hits = min(len(rel_set), k)
        idcg = sum(1.0 / math.log2(i + 1.0) for i in range(1, ideal_hits + 1))
        ndcg_total += (dcg / idcg) if idcg > 0.0 else 0.0
        mrr_total += rr

    if valid_queries == 0:
        return RouteEvalMetrics(
            ndcg_at_k=0.0,
            mrr=0.0,
            status_code="ALL_EMPTY_OR_UNLABELED",
            empty_query_count=empty_queries,
            evaluated_count=0,
        )
    status = "OK_WITH_EMPTY_SUBSET" if empty_queries > 0 else "OK"
    return RouteEvalMetrics(
        ndcg_at_k=round(ndcg_total / valid_queries, 6),
        mrr=round(mrr_total / valid_queries, 6),
        status_code=status,
        empty_query_count=empty_queries,
        evaluated_count=valid_queries,
    )
