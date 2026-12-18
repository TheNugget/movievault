from datetime import datetime, timezone
from math import floor
from typing import Generic, TypeVar

from pydantic import BaseModel, Field, computed_field


class ErrorDetail(BaseModel):
    code: str
    message: str
    details: list[dict] = Field(default_factory=list)


T = TypeVar("T")


class Pagination(BaseModel):
    page: int
    page_size: int
    total: int
    total_pages: int


class Page(BaseModel, Generic[T]):
    data: list[T]
    pagination: Pagination


class TitleOut(BaseModel):
    id: int
    title_type: str
    primary_title: str
    original_title: str | None
    start_year: int | None
    end_year: int | None
    runtime_minutes: int | None
    is_adult: bool
    imdb_tconst: str | None

    model_config = {"from_attributes": True}


class PersonOut(BaseModel):
    id: int
    primary_name: str
    birth_year: int | None
    death_year: int | None
    imdb_nconst: str | None
    professions: list[str] = Field(default_factory=list)

    model_config = {"from_attributes": True}


class ImportJobOut(BaseModel):
    id: int
    dataset_name: str
    status: str
    started_at: datetime | None
    finished_at: datetime | None
    records_processed: int
    records_inserted: int
    records_updated: int
    records_skipped: int
    records_failed: int
    records_total: int | None
    current_line: int
    batch_size: int
    records_per_second: float | None

    @computed_field
    @property
    def elapsed_seconds(self) -> int:
        end = self.finished_at or datetime.now(timezone.utc)
        start = self.started_at
        if start is None:
            return 0
        return max(0, floor((end - start).total_seconds()))

    @computed_field
    @property
    def progress_percent(self) -> float | None:
        if not self.records_total:
            return None
        return min(100.0, round(self.records_processed / self.records_total * 100, 2))

    model_config = {"from_attributes": True}


class DatasetImportSettingOut(BaseModel):
    dataset_name: str
    batch_size: int

    model_config = {"from_attributes": True}


class DatasetImportSettingUpdate(BaseModel):
    batch_size: int = Field(ge=100, le=1000000)


class ImportErrorOut(BaseModel):
    id: int
    dataset_name: str
    line_number: int | None
    external_key: str | None
    phase: str
    error_code: str
    error_message: str

    model_config = {"from_attributes": True}


class DashboardStats(BaseModel):
    total_titles: int
    total_movies: int
    total_tv_series: int
    total_episodes: int
    total_people: int
    total_characters: int
    total_companies: int
