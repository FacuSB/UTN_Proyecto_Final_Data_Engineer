from datetime import date, datetime
from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict


class ApiModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Competition(ApiModel):
    competition_code: str
    season: int
    competition_id: Optional[int]
    competition_name: Optional[str]
    competition_type: Optional[str]
    season_id: Optional[int]
    season_start_date: Optional[date]
    season_end_date: Optional[date]
    area_code: Optional[str]
    area_name: Optional[str]
    format: Optional[str]


class Team(ApiModel):
    team_id: int
    name: str
    short_name: Optional[str]
    tla: Optional[str]
    founded: Optional[int]
    address: Optional[str]
    venue: Optional[str]
    club_colors: Optional[str]
    website: Optional[str]
    crest_url: Optional[str]
    area_id: Optional[int]
    area_code: Optional[str]
    area_name: Optional[str]
    coach_id: Optional[int]
    coach_name: Optional[str]
    coach_nationality: Optional[str]
    coach_date_of_birth: Optional[date]
    last_updated: Optional[datetime]
    competition_codes: list[str]


class Match(ApiModel):
    competition_code: str
    season: int
    match_id: int
    utc_date: datetime
    status: str
    matchday: Optional[int]
    stage: str
    group_name: Optional[str]
    venue: Optional[str]
    area_code: Optional[str]
    area_name: Optional[str]
    competition_id: Optional[int]
    competition_name: Optional[str]
    competition_type: Optional[str]
    season_start_date: Optional[date]
    season_end_date: Optional[date]
    home_team_id: int
    home_team_name: Optional[str]
    home_team_short_name: Optional[str]
    home_team_tla: Optional[str]
    away_team_id: int
    away_team_name: Optional[str]
    away_team_short_name: Optional[str]
    away_team_tla: Optional[str]
    score_winner: Optional[str]
    score_duration: Optional[str]
    score_full_time_home: Optional[int]
    score_full_time_away: Optional[int]
    score_half_time_home: Optional[int]
    score_half_time_away: Optional[int]
    phase_scope: Literal["LEAGUE", "KNOCKOUT"]
    result_1x2: Optional[str]
    is_finished: bool


class TeamSeasonStats(ApiModel):
    competition_code: str
    season: int
    team_id: int
    phase_scope: Literal["LEAGUE", "KNOCKOUT"]
    venue_scope: Literal["TOTAL", "HOME", "AWAY"]
    played: int
    won: int
    drawn: int
    lost: int
    goals_for: Optional[int]
    goals_against: Optional[int]
    goal_difference: Optional[int]
    points: Optional[int]
    clean_sheets: Optional[int]
    failed_to_score: Optional[int]
    form_last5: Optional[str]
    last_match_utc: Optional[datetime]
    is_complete: bool
    matches_remaining: Optional[int]
    source: Literal["calculated"]
    computed_from_max_source_update: Optional[datetime]
    computed_at: datetime


class Standing(ApiModel):
    competition_code: str
    season: int
    standing_type: str
    stage: str
    group_name: Optional[str]
    team_id: int
    position: int
    played: int
    won: int
    draw: int
    lost: int
    points: int
    goals_for: int
    goals_against: int
    goal_difference: int
    form: Optional[str]
    source_matchday: Optional[int]
    source: Literal["official"]
    first_seen_utc: datetime
    last_seen_utc: datetime


class Scorer(ApiModel):
    competition_code: str
    season: int
    rank_in_source: int
    player_id: int
    player_name: str
    nationality: Optional[str]
    position: Optional[str]
    team_id: Optional[int]
    played_matches: Optional[int]
    goals: int
    assists: Optional[int]
    penalties: Optional[int]
    limit_requested: int
    source: Literal["official"]
    first_seen_utc: datetime
    last_seen_utc: datetime


class FreshnessRecord(ApiModel):
    dataset: str
    last_successful_run_utc: Optional[datetime]
    source_data_as_of: Optional[datetime]
    row_count: Optional[int]


class CompetitionsResponse(ApiModel):
    source: Literal["gold"]
    data_as_of: Optional[datetime]
    items: list[Competition]


class TeamsResponse(ApiModel):
    source: Literal["gold"]
    data_as_of: Optional[datetime]
    items: list[Team]


class TeamResponse(ApiModel):
    source: Literal["gold"]
    data_as_of: Optional[datetime]
    team: Team


class MatchesResponse(ApiModel):
    source: Literal["gold"]
    data_as_of: Optional[datetime]
    items: list[Match]


class MatchResponse(ApiModel):
    source: Literal["gold"]
    data_as_of: Optional[datetime]
    match: Match


class TeamSeasonStatsResponse(ApiModel):
    source: Literal["calculated"]
    data_as_of: Optional[datetime]
    items: list[TeamSeasonStats]


class StandingsResponse(ApiModel):
    source: Literal["official"]
    data_as_of: Optional[datetime]
    as_of: Optional[datetime]
    items: list[Standing]


class ScorersResponse(ApiModel):
    source: Literal["official"]
    data_as_of: Optional[datetime]
    as_of: Optional[datetime]
    items: list[Scorer]


class FreshnessResponse(ApiModel):
    source: Literal["gold"]
    data_as_of: Optional[datetime]
    items: list[FreshnessRecord]
