"""All configuration comes from environment variables (or a local .env)."""

from functools import lru_cache

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str
    redis_url: str
    rabbitmq_url: str
    jwt_secret: str = Field(min_length=32)
    payment_webhook_secret: str = Field(min_length=8)

    @field_validator("jwt_secret", "payment_webhook_secret")
    @classmethod
    def not_a_placeholder(cls, v: str) -> str:
        if v.lower().startswith("change-me"):
            raise ValueError("still the example value; run scripts/init-env.sh")
        return v

    db_pool_size: int = 15
    db_max_overflow: int = 10
    db_statement_timeout_ms: int = 10_000
    redis_timeout_seconds: float = 5.0
    queue_prefix: str = "tomato"

    jwt_ttl_seconds: int = 12 * 3600
    max_body_bytes: int = 64 * 1024
    cors_origins: str = ""
    metrics_token: str = ""
    worker_metrics_port: int = 0

    # Evaluation. Ad-hoc items let a caller name and price items that are not on a
    # menu; that is only acceptable for test traffic, so it follows EVAL_ENABLED.
    eval_enabled: bool = False
    mock_payments_enabled: bool = False
    mock_payments_webhook_url: str = "http://localhost:8000/api/payments/webhook"

    webhook_tolerance_seconds: int = 300
    auto_accept_on_payment: bool = False

    # Riders and dispatch
    rider_offline_seconds: int = 60
    rider_stale_seconds: int = 15  # three missed pings: still online, but offered orders last
    # A rider who accepted but went silent this long before pickup loses the order. 0 turns it off.
    rider_abandon_seconds: int = 300
    offer_ttl_seconds: float = 30.0
    dispatch_radius_m: float = 5000
    dispatch_candidates: int = 200
    dispatch_retry_max_seconds: float = 5.0
    dispatch_prefetch: int = 16
    dispatch_max_retries: int = 5
    expiry_poll_seconds: float = 0.5
    outbox_poll_seconds: float = 0.1

    # Batching
    batch_max_orders: int = 2
    batch_pickup_radius_m: float = 1000
    batch_drop_radius_m: float = 1500
    batch_max_angle_deg: float = 60
    batch_max_detour_m: float = 2000

    # Surge
    surge_zone_degrees: float = 0.03
    surge_min_orders: int = 3
    surge_ratio: float = 1.5
    surge_max_radius_m: float = 10_000
    surge_batch_bonus_m: float = 1500

    # ETA
    eta_speed_mps: float = 5.5  # about 20 km/h door to door
    eta_road_factor: float = 1.35  # straight line -> street distance
    eta_stop_seconds: int = 90  # handover at a restaurant or doorstep
    eta_min_leg_seconds: int = 60
    eta_dispatch_seconds: int = 120  # allowance while no rider is assigned
    default_prep_seconds: int = 900

    # Tracking
    sse_heartbeat_seconds: float = 15
    sse_queue_size: int = 64
    track_stream_maxlen: int = 500
    track_stream_ttl_seconds: int = 24 * 3600

    rate_limits_enabled: bool = True

    llm_base_url: str = "https://api.openai.com/v1"
    llm_api_key: str = ""
    llm_model: str = "gpt-4o-mini"
    llm_timeout_seconds: float = 12  # for the whole conversation, however many calls it takes


@lru_cache
def get_settings() -> Settings:
    return Settings()  # type: ignore[call-arg]
