"""Servidor HTTP de solo lectura sobre la capa Gold.

Uso local: uvicorn api.main:app --reload
"""

import hmac
import logging
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Annotated, Any, Literal, Optional

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Path, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse, RedirectResponse, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import AfterValidator, BaseModel, BeforeValidator, ConfigDict
from starlette.exceptions import HTTPException as StarletteHTTPException

from api.gold_repository import (
    ENV_VARIABLES,
    GoldDataUnavailableError,
    GoldEntityNotFoundError,
    GoldRepository,
)
from api.models import (
    ApiModel,
    CompetitionsResponse,
    FreshnessResponse,
    MatchResponse,
    MatchesResponse,
    ScorersResponse,
    StandingsResponse,
    TeamResponse,
    TeamSeasonStatsResponse,
    TeamsResponse,
)

logger = logging.getLogger("uvicorn.error")

# Gold cambia dos veces por dia; no hace falta consultar R2 en cada solicitud.
VERSION_CHECK_SECONDS = 60
MIN_YEAR, MAX_YEAR = 1900, 2100
MAX_ID = 2**63 - 1
TOKEN_VARIABLE = "GOLD_API_TOKEN"
MIN_TOKEN_LENGTH = 32


class ErrorDetail(BaseModel):
    model_config = ConfigDict(extra="forbid")

    code: Literal[
        "unauthorized",
        "not_found",
        "method_not_allowed",
        "invalid_parameter",
        "internal_error",
        "data_unavailable",
    ]
    message: str


class ErrorResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    error: ErrorDetail


class HealthResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: Literal["ok"]


def _reject_numeric_date(value: Any) -> Any:
    # Pydantic interpreta "2026" como segundos desde 1970.
    try:
        float(value)
    except (TypeError, ValueError):
        return value
    raise ValueError("Usar una fecha ISO 8601, por ejemplo 2026-12-14T00:00:00Z.")


def _to_utc(value: datetime) -> datetime:
    if not MIN_YEAR <= value.year <= MAX_YEAR:
        raise ValueError(f"El año debe estar entre {MIN_YEAR} y {MAX_YEAR}.")
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


UtcDatetime = Annotated[
    datetime, BeforeValidator(_reject_numeric_date), AfterValidator(_to_utc)
]
Season = Annotated[
    Optional[int],
    Query(
        ge=MIN_YEAR,
        le=MAX_YEAR,
        description="Año de inicio de la temporada. Por defecto, la configurada.",
    ),
]
CODE_PATTERN = "^[A-Za-z0-9]{1,10}$"
CompetitionCode = Annotated[
    Optional[str],
    Query(pattern=CODE_PATTERN, description="Código de la competición: PL o CL."),
]
Code = Annotated[
    str, Path(pattern=CODE_PATTERN, description="Código de la competición: PL o CL.")
]
AsOf = Annotated[
    Optional[UtcDatetime],
    Query(
        description=(
            "Devuelve la versión conocida en ese momento. "
            "Sin zona horaria se toma como UTC."
        )
    ),
]


def uses_environment() -> bool:
    """Indica si la conexion viene de variables GOLD_API_*, como en Render."""
    return any(os.environ.get(variable) for variable in ENV_VARIABLES.values())


def load_token() -> Optional[str]:
    """Lee el token; solo es opcional al usar config.conf en la PC."""
    token = os.environ.get(TOKEN_VARIABLE, "").strip()
    if not token:
        if uses_environment():
            raise ValueError(f"Falta la variable de entorno {TOKEN_VARIABLE}.")
        logger.warning("%s no está definida: la API no pide token.", TOKEN_VARIABLE)
        return None
    if len(token) < MIN_TOKEN_LENGTH:
        raise ValueError(
            f"{TOKEN_VARIABLE} debe tener al menos {MIN_TOKEN_LENGTH} caracteres."
        )
    return token


bearer = HTTPBearer(
    scheme_name="ApiToken",
    description="Token de acceso de la API.",
    auto_error=False,
)


def require_token(
    request: Request,
    credentials: Annotated[
        Optional[HTTPAuthorizationCredentials], Depends(bearer)
    ],
) -> None:
    expected = request.app.state.token
    if expected is None:
        return
    received = credentials.credentials if credentials else ""
    # compare_digest evita deducir el token midiendo el tiempo de respuesta.
    if not hmac.compare_digest(received.encode("utf-8"), expected.encode("utf-8")):
        raise HTTPException(401, headers={"WWW-Authenticate": "Bearer"})


def load_repository() -> GoldRepository:
    """Usa las variables GOLD_API_* si hay alguna; si no, config/config.conf."""
    if uses_environment():
        return GoldRepository.from_env(version_check_seconds=VERSION_CHECK_SECONDS)
    return GoldRepository.from_config(version_check_seconds=VERSION_CHECK_SECONDS)


def get_repository(request: Request) -> GoldRepository:
    return request.app.state.repository


Repository = Annotated[GoldRepository, Depends(get_repository)]


def _json(model: ApiModel) -> Response:
    # El repositorio ya valido el modelo; se evita que FastAPI lo repita.
    return Response(model.model_dump_json(), media_type="application/json")


def _error(
    status: int, code: str, message: str, headers: Optional[dict] = None
) -> JSONResponse:
    return JSONResponse(
        {"error": {"code": code, "message": message}},
        status_code=status,
        headers=headers,
    )


def _require_competition(
    repository: GoldRepository, code: str, season: Optional[int]
) -> None:
    competitions = repository.list_competitions(season=season).items
    if code.upper() not in {item.competition_code for item in competitions}:
        raise GoldEntityNotFoundError(
            f"No existe la competición {code.upper()} en la temporada consultada."
        )


INVALID = {422: {"model": ErrorResponse, "description": "Parámetro inválido."}}
NOT_FOUND = {
    404: {
        "model": ErrorResponse,
        "description": "No existe el recurso en la temporada consultada.",
    }
}

router = APIRouter(
    prefix="/v1",
    dependencies=[Depends(require_token)],
    responses={
        401: {
            "model": ErrorResponse,
            "description": "Falta el token o es incorrecto.",
        },
        500: {"model": ErrorResponse, "description": "Error inesperado."},
        503: {
            "model": ErrorResponse,
            "description": "No se pueden leer los datos Gold.",
        },
    },
)


@router.get(
    "/competitions",
    operation_id="listCompetitions",
    summary="Listar competiciones",
    tags=["Competiciones"],
    response_model=CompetitionsResponse,
    responses=INVALID,
)
def list_competitions(repository: Repository, season: Season = None):
    return _json(repository.list_competitions(season=season))


@router.get(
    "/teams",
    operation_id="listTeams",
    summary="Listar equipos",
    tags=["Equipos"],
    response_model=TeamsResponse,
    responses=INVALID,
)
def list_teams(
    repository: Repository,
    competition_code: CompetitionCode = None,
    season: Season = None,
):
    return _json(
        repository.list_teams(competition_code=competition_code, season=season)
    )


@router.get(
    "/teams/{team_id}",
    operation_id="getTeam",
    summary="Obtener un equipo",
    tags=["Equipos"],
    response_model=TeamResponse,
    responses={**INVALID, **NOT_FOUND},
)
def get_team(
    repository: Repository,
    team_id: Annotated[int, Path(ge=1, le=MAX_ID, description="ID del equipo.")],
    season: Season = None,
):
    return _json(repository.get_team(team_id, season=season))


@router.get(
    "/matches",
    operation_id="listMatches",
    summary="Listar partidos",
    tags=["Partidos"],
    response_model=MatchesResponse,
    responses=INVALID,
)
def list_matches(
    repository: Repository,
    competition_code: CompetitionCode = None,
    season: Season = None,
    status: Annotated[
        Optional[str],
        Query(description="Estado del partido, por ejemplo FINISHED o TIMED."),
    ] = None,
    date_from: Annotated[
        Optional[UtcDatetime],
        Query(description="Desde, inclusive. Sin zona horaria se toma como UTC."),
    ] = None,
    date_to: Annotated[
        Optional[UtcDatetime],
        Query(description="Hasta, inclusive. Sin zona horaria se toma como UTC."),
    ] = None,
):
    if date_from is not None and date_to is not None and date_from > date_to:
        return _error(
            422,
            "invalid_parameter",
            "date_from no puede ser posterior a date_to.",
        )
    return _json(
        repository.list_matches(
            competition_code=competition_code,
            season=season,
            status=status,
            date_from=date_from,
            date_to=date_to,
        )
    )


@router.get(
    "/matches/{match_id}",
    operation_id="getMatch",
    summary="Obtener un partido",
    tags=["Partidos"],
    response_model=MatchResponse,
    responses={**INVALID, **NOT_FOUND},
)
def get_match(
    repository: Repository,
    match_id: Annotated[int, Path(ge=1, le=MAX_ID, description="ID del partido.")],
    season: Season = None,
):
    return _json(repository.get_match(match_id, season=season))


@router.get(
    "/competitions/{code}/team-stats",
    operation_id="getTeamStats",
    summary="Estadísticas calculadas por equipo",
    tags=["Competiciones"],
    response_model=TeamSeasonStatsResponse,
    responses={**INVALID, **NOT_FOUND},
)
def get_team_stats(
    repository: Repository,
    code: Code,
    season: Season = None,
    is_complete: Annotated[
        Optional[bool],
        Query(description="Filtra según si quedan partidos pendientes."),
    ] = None,
):
    _require_competition(repository, code, season)
    return _json(
        repository.get_team_stats(code, season=season, is_complete=is_complete)
    )


@router.get(
    "/competitions/{code}/standings",
    operation_id="getStandings",
    summary="Tabla de posiciones oficial",
    tags=["Competiciones"],
    response_model=StandingsResponse,
    responses={**INVALID, **NOT_FOUND},
)
def get_standings(
    repository: Repository,
    code: Code,
    season: Season = None,
    standing_type: Annotated[
        Literal["TOTAL", "HOME", "AWAY", "ALL"],
        Query(description="Tipo de tabla. ALL devuelve los tres tipos."),
    ] = "TOTAL",
    stage: Annotated[
        Optional[str], Query(description="Etapa de la competición.")
    ] = None,
    group_name: Annotated[
        Optional[str], Query(description="Grupo, con coincidencia exacta.")
    ] = None,
    as_of: AsOf = None,
):
    _require_competition(repository, code, season)
    return _json(
        repository.get_standings(
            code,
            season=season,
            as_of=as_of,
            standing_type=None if standing_type == "ALL" else standing_type,
            stage=stage,
            group_name=group_name,
        )
    )


@router.get(
    "/competitions/{code}/scorers",
    operation_id="getScorers",
    summary="Goleadores oficiales",
    tags=["Competiciones"],
    response_model=ScorersResponse,
    responses={**INVALID, **NOT_FOUND},
)
def get_scorers(
    repository: Repository,
    code: Code,
    season: Season = None,
    as_of: AsOf = None,
):
    _require_competition(repository, code, season)
    return _json(repository.get_scorers(code, season=season, as_of=as_of))


@router.get(
    "/meta/freshness",
    operation_id="getFreshness",
    summary="Frescura de las tablas Gold",
    tags=["Operación"],
    response_model=FreshnessResponse,
)
def get_freshness(repository: Repository):
    return _json(repository.get_freshness())


def _handle_not_found(request: Request, error: GoldEntityNotFoundError):
    return _error(404, "not_found", str(error))


def _handle_unavailable(request: Request, error: GoldDataUnavailableError):
    logger.error("Gold no disponible: %s", error, exc_info=error)
    return _error(
        503,
        "data_unavailable",
        "Los datos no están disponibles en este momento. Probar más tarde.",
    )


def _handle_validation(request: Request, error: RequestValidationError):
    names = sorted({str(item["loc"][-1]) for item in error.errors()})
    return _error(
        422, "invalid_parameter", f"Valor inválido en: {', '.join(names)}."
    )


def _handle_http(request: Request, error: StarletteHTTPException):
    headers = dict(error.headers) if error.headers else None
    if error.status_code == 401:
        return _error(
            401, "unauthorized", "Falta el token o es incorrecto.", headers
        )
    if error.status_code == 404:
        return _error(404, "not_found", "No existe la ruta solicitada.", headers)
    if error.status_code == 405:
        return _error(
            405, "method_not_allowed", "La API solo admite GET.", headers
        )
    return _error(error.status_code, "internal_error", "Error inesperado.", headers)


def _handle_unexpected(request: Request, error: Exception):
    # Uvicorn registra el detalle; al cliente no se le informa.
    return _error(500, "internal_error", "Error inesperado.")


def create_app(
    repository: Optional[GoldRepository] = None, token: Optional[str] = None
) -> FastAPI:
    """Con un repositorio inyectado (tests) usa el token recibido."""

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if repository is None:
            app.state.token = load_token()
            app.state.repository = load_repository()
        else:
            app.state.token = token
            app.state.repository = repository
        yield

    app = FastAPI(
        title="API de fútbol (capa Gold)",
        version="1.0.0",
        description=(
            "API de solo lectura con datos de la Premier League y la Champions "
            "League. Los datos provienen de football-data.org y se actualizan "
            "según la programación del pipeline."
        ),
        lifespan=lifespan,
    )
    app.add_middleware(GZipMiddleware, minimum_size=1000, compresslevel=5)
    app.add_exception_handler(GoldEntityNotFoundError, _handle_not_found)
    app.add_exception_handler(GoldDataUnavailableError, _handle_unavailable)
    app.add_exception_handler(RequestValidationError, _handle_validation)
    app.add_exception_handler(StarletteHTTPException, _handle_http)
    app.add_exception_handler(Exception, _handle_unexpected)
    app.include_router(router)

    @app.get("/", include_in_schema=False)
    def root():
        return RedirectResponse("/docs")

    @app.get(
        "/health",
        operation_id="getHealth",
        summary="Estado del servidor",
        tags=["Operación"],
        response_model=HealthResponse,
    )
    async def health():
        return {"status": "ok"}

    return app


app = create_app()
