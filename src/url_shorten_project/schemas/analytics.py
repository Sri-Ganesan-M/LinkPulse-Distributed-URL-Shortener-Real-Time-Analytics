from datetime import datetime

from pydantic import BaseModel


class URLAnalyticsResponse(BaseModel):
    short_code: str
    total_clicks: int
    first_click: datetime | None
    last_click: datetime | None


class TopURLItem(BaseModel):
    short_code: str
    total_clicks: int


class TopURLsResponse(BaseModel):
    results: list[TopURLItem]


class HourlyAnalyticsItem(BaseModel):
    hour: datetime
    total_clicks: int


class HourlyAnalyticsResponse(BaseModel):
    results: list[HourlyAnalyticsItem]


class AnalyticsOverviewResponse(BaseModel):
    total_clicks: int
    unique_urls: int
    active_hours: int