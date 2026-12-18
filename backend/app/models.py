from datetime import date, datetime
from enum import Enum
from typing import Optional

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import TSVECTOR
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db import Base


class TimestampMixin:
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=datetime.utcnow)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=datetime.utcnow, onupdate=datetime.utcnow
    )


class Source(TimestampMixin, Base):
    __tablename__ = "sources"
    id: Mapped[int] = mapped_column(primary_key=True)
    code: Mapped[str] = mapped_column(String(50), unique=True)
    name: Mapped[str] = mapped_column(String(200))
    home_url: Mapped[Optional[str]] = mapped_column(String(500), nullable=True)
    terms_url: Mapped[Optional[str]] = mapped_column(String(500), nullable=True)


class ExternalIdentifier(TimestampMixin, Base):
    __tablename__ = "external_identifiers"
    __table_args__ = (UniqueConstraint("source_id", "entity_type", "external_key"),)
    id: Mapped[int] = mapped_column(primary_key=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id"))
    entity_type: Mapped[str] = mapped_column(String(50))
    entity_id: Mapped[int] = mapped_column(Integer)
    external_key: Mapped[str] = mapped_column(String(100))


class Title(TimestampMixin, Base):
    __tablename__ = "titles"
    id: Mapped[int] = mapped_column(primary_key=True)
    title_type: Mapped[str] = mapped_column(String(50), index=True)
    primary_title: Mapped[str] = mapped_column(Text, index=True)
    original_title: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    start_year: Mapped[Optional[int]] = mapped_column(Integer, nullable=True, index=True)
    end_year: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    runtime_minutes: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    is_adult: Mapped[bool] = mapped_column(Boolean, default=False)
    search_vector: Mapped[Optional[str]] = mapped_column(TSVECTOR, nullable=True)
    imdb_tconst: Mapped[Optional[str]] = mapped_column(String(20), unique=True, nullable=True)
    genres: Mapped[list["Genre"]] = relationship(
        secondary="title_genres", back_populates="titles", lazy="selectin"
    )


class Genre(TimestampMixin, Base):
    __tablename__ = "genres"
    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(100), unique=True)
    normalized_name: Mapped[str] = mapped_column(String(100), unique=True)
    titles: Mapped[list["Title"]] = relationship(
        secondary="title_genres", back_populates="genres", lazy="selectin"
    )


class TitleGenre(Base):
    __tablename__ = "title_genres"
    __table_args__ = (UniqueConstraint("title_id", "genre_id"),)
    title_id: Mapped[int] = mapped_column(ForeignKey("titles.id"), primary_key=True)
    genre_id: Mapped[int] = mapped_column(ForeignKey("genres.id"), primary_key=True)


class TitleAlias(TimestampMixin, Base):
    __tablename__ = "title_aliases"
    __table_args__ = (UniqueConstraint("title_id", "source_external_key"),)
    id: Mapped[int] = mapped_column(primary_key=True)
    title_id: Mapped[int] = mapped_column(ForeignKey("titles.id"), index=True)
    source_external_key: Mapped[Optional[str]] = mapped_column(String(100), nullable=True)
    title: Mapped[str] = mapped_column(Text)
    region: Mapped[Optional[str]] = mapped_column(String(10), nullable=True)
    language: Mapped[Optional[str]] = mapped_column(String(10), nullable=True)
    types: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    attributes: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    is_original_title: Mapped[bool] = mapped_column(Boolean, default=False)


class Rating(TimestampMixin, Base):
    __tablename__ = "ratings"
    __table_args__ = (UniqueConstraint("title_id", "source_id"),)
    id: Mapped[int] = mapped_column(primary_key=True)
    title_id: Mapped[int] = mapped_column(ForeignKey("titles.id"), index=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id"))
    average_rating: Mapped[float] = mapped_column(Numeric(3, 1))
    vote_count: Mapped[int] = mapped_column(Integer)


class Season(TimestampMixin, Base):
    __tablename__ = "seasons"
    __table_args__ = (UniqueConstraint("series_title_id", "season_number"),)
    id: Mapped[int] = mapped_column(primary_key=True)
    series_title_id: Mapped[int] = mapped_column(ForeignKey("titles.id"), index=True)
    season_number: Mapped[int] = mapped_column(Integer)


class Episode(TimestampMixin, Base):
    __tablename__ = "episodes"
    __table_args__ = (UniqueConstraint("series_title_id", "episode_title_id"),)
    id: Mapped[int] = mapped_column(primary_key=True)
    series_title_id: Mapped[int] = mapped_column(ForeignKey("titles.id"), index=True)
    episode_title_id: Mapped[int] = mapped_column(ForeignKey("titles.id"), unique=True)
    season_id: Mapped[Optional[int]] = mapped_column(ForeignKey("seasons.id"), nullable=True)
    season_number: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    episode_number: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)


class Person(TimestampMixin, Base):
    __tablename__ = "people"
    id: Mapped[int] = mapped_column(primary_key=True)
    primary_name: Mapped[str] = mapped_column(Text, index=True)
    birth_year: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    death_year: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    imdb_nconst: Mapped[Optional[str]] = mapped_column(String(20), unique=True, nullable=True)
    search_vector: Mapped[Optional[str]] = mapped_column(TSVECTOR, nullable=True)


class Profession(TimestampMixin, Base):
    __tablename__ = "professions"
    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(100), unique=True)


class PersonProfession(Base):
    __tablename__ = "person_professions"
    __table_args__ = (UniqueConstraint("person_id", "profession_id"),)
    person_id: Mapped[int] = mapped_column(ForeignKey("people.id"), primary_key=True)
    profession_id: Mapped[int] = mapped_column(ForeignKey("professions.id"), primary_key=True)


class Character(TimestampMixin, Base):
    __tablename__ = "characters"
    __table_args__ = (UniqueConstraint("source_id", "source_external_key"),)
    id: Mapped[int] = mapped_column(primary_key=True)
    canonical_name: Mapped[str] = mapped_column(Text)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id"))
    source_external_key: Mapped[Optional[str]] = mapped_column(String(200), nullable=True)


class Credit(TimestampMixin, Base):
    __tablename__ = "credits"
    __table_args__ = (UniqueConstraint("source_id", "source_external_key"),)
    id: Mapped[int] = mapped_column(primary_key=True)
    title_id: Mapped[int] = mapped_column(ForeignKey("titles.id"), index=True)
    person_id: Mapped[int] = mapped_column(ForeignKey("people.id"), index=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id"))
    source_external_key: Mapped[Optional[str]] = mapped_column(String(200), nullable=True)
    credit_type: Mapped[str] = mapped_column(String(30), index=True)
    department: Mapped[Optional[str]] = mapped_column(String(100), nullable=True)
    job: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    ordering: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)


class CharacterAppearance(TimestampMixin, Base):
    __tablename__ = "character_appearances"
    __table_args__ = (UniqueConstraint("credit_id", "character_id"),)
    id: Mapped[int] = mapped_column(primary_key=True)
    character_id: Mapped[int] = mapped_column(ForeignKey("characters.id"), index=True)
    credit_id: Mapped[int] = mapped_column(ForeignKey("credits.id"), index=True)
    title_id: Mapped[int] = mapped_column(ForeignKey("titles.id"), index=True)
    person_id: Mapped[int] = mapped_column(ForeignKey("people.id"), index=True)
    portrayal_type: Mapped[str] = mapped_column(String(30), default="unknown")


class ImportJob(TimestampMixin, Base):
    __tablename__ = "import_jobs"
    id: Mapped[int] = mapped_column(primary_key=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id"))
    dataset_name: Mapped[str] = mapped_column(String(100))
    job_type: Mapped[str] = mapped_column(String(30), default="full_refresh")
    status: Mapped[str] = mapped_column(String(30), default="queued", index=True)
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    snapshot_path: Mapped[Optional[str]] = mapped_column(String(500), nullable=True)
    snapshot_sha256: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    snapshot_size: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    batch_size: Mapped[int] = mapped_column(Integer, default=5000)
    records_processed: Mapped[int] = mapped_column(Integer, default=0)
    records_inserted: Mapped[int] = mapped_column(Integer, default=0)
    records_updated: Mapped[int] = mapped_column(Integer, default=0)
    records_skipped: Mapped[int] = mapped_column(Integer, default=0)
    records_failed: Mapped[int] = mapped_column(Integer, default=0)
    records_total: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    current_line: Mapped[int] = mapped_column(BigInteger, default=0)
    current_byte_offset: Mapped[int] = mapped_column(BigInteger, default=0)
    records_per_second: Mapped[Optional[float]] = mapped_column(Float, nullable=True)


class ImportCheckpoint(TimestampMixin, Base):
    __tablename__ = "import_checkpoints"
    id: Mapped[int] = mapped_column(primary_key=True)
    job_id: Mapped[int] = mapped_column(ForeignKey("import_jobs.id"), index=True)
    dataset_name: Mapped[str] = mapped_column(String(100))
    phase: Mapped[str] = mapped_column(String(50))
    line_number: Mapped[int] = mapped_column(BigInteger, default=0)
    byte_offset: Mapped[int] = mapped_column(BigInteger, default=0)
    records_processed: Mapped[int] = mapped_column(Integer, default=0)


class ImportError(TimestampMixin, Base):
    __tablename__ = "import_errors"
    id: Mapped[int] = mapped_column(primary_key=True)
    job_id: Mapped[int] = mapped_column(ForeignKey("import_jobs.id"), index=True)
    dataset_name: Mapped[str] = mapped_column(String(100))
    line_number: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    external_key: Mapped[Optional[str]] = mapped_column(String(100), nullable=True)
    phase: Mapped[str] = mapped_column(String(50))
    error_code: Mapped[str] = mapped_column(String(100))
    error_message: Mapped[str] = mapped_column(Text)
    raw_data: Mapped[Optional[str]] = mapped_column(Text, nullable=True)


class DatasetImportSetting(TimestampMixin, Base):
    __tablename__ = "dataset_import_settings"
    dataset_name: Mapped[str] = mapped_column(String(100), primary_key=True)
    batch_size: Mapped[int] = mapped_column(Integer, default=5000)
