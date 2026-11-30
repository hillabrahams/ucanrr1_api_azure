from fastapi import FastAPI, HTTPException, status, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, EmailStr, Field, ConfigDict
from typing import Optional, List, Literal
import pyodbc
from datetime import datetime, date
from contextlib import contextmanager
import os
import json
import firebase_admin
from firebase_admin import credentials, auth as firebase_auth

# Load .env file when running locally (no-op if file doesn't exist)
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

# Interactive docs (/docs, /redoc, /openapi.json) are off unless ENABLE_DOCS=true.
_docs = os.environ.get("ENABLE_DOCS", "").strip().lower() == "true"
app = FastAPI(title="UCANRR1 API", version="2.0.0",
              docs_url="/docs" if _docs else None,
              redoc_url="/redoc" if _docs else None,
              openapi_url="/openapi.json" if _docs else None)

# ==================== FIREBASE INITIALIZATION ====================
# Supports two methods:
#   1. FIREBASE_SERVICE_ACCOUNT_JSON env var - JSON string (recommended for Azure)
#   2. FIREBASE_SERVICE_ACCOUNT_PATH env var  - path to JSON file (local dev)

_firebase_json_str = os.environ.get("FIREBASE_SERVICE_ACCOUNT_JSON")
if _firebase_json_str:
    _cred = credentials.Certificate(json.loads(_firebase_json_str))
    firebase_admin.initialize_app(_cred)
else:
    _firebase_service_account = os.environ.get(
        "FIREBASE_SERVICE_ACCOUNT_PATH",
        os.path.join(os.path.dirname(__file__), "ucanrr-firebase-adminsdk-fbsvc-29b05a8759.json")
    )
    if os.path.exists(_firebase_service_account):
        _cred = credentials.Certificate(_firebase_service_account)
        firebase_admin.initialize_app(_cred)
    else:
        raise RuntimeError(
            "Firebase credentials not configured. Set FIREBASE_SERVICE_ACCOUNT_JSON "
            "(JSON string) or FIREBASE_SERVICE_ACCOUNT_PATH (file path) environment variable."
        )

# ==================== CALLER IDENTITY ====================
# Installed before CORS so CORS stays the outermost middleware. AUTH_MODE
# (off / report / enforce) is an App Service setting; see api_auth.py.
import logging
log_study = logging.getLogger("ucanrr.study.ingest")
from api_auth import install_auth, AUTH_MODE
install_auth(app)
from api_authz import (require_body_access, deny as authz_deny, is_admin as authz_is_admin,
                       visible_client_ids, forget_caller)

# ==================== CORS CONFIGURATION ====================

_raw_origins = os.environ.get(
    "ALLOWED_ORIGINS",
    "http://localhost:8000,https://ucanrr.com,https://www.ucanrr.com"
)
_allowed_origins = [o.strip() for o in _raw_origins.split(",") if o.strip()]

app.add_middleware(
    CORSMiddleware,
    allow_origins=_allowed_origins,
    allow_credentials=True,
    allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
    allow_headers=["*"],
)

# ==================== STUDY PAGES ====================
# /study/* endpoints for annotate, adjudicate, coordinator and monitor pages.
from study_router import (router as study_router, ingest_entry as study_ingest_entry,
                           ingest_assessment_response as study_ingest_assessment_response,
                           ingest_reminder_delivery as study_ingest_reminder_delivery)
app.include_router(study_router)

# ==================== DATABASE CONFIGURATION ====================
# Azure: set AZURE_SQL_CONNECTION_STRING in App Service > Configuration > Application settings
# Full ODBC connection string, e.g.:
#   DRIVER={ODBC Driver 18 for SQL Server};SERVER=<server>.database.windows.net;
#   DATABASE=<db>;UID=<user>;PWD=<password>;
#   Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;

CONNECTION_STRING = os.environ.get(
    "AZURE_SQL_CONNECTION_STRING",
    "PLACEHOLDER_REPLACE_WITH_AZURE_SQL_CONNECTION_STRING"
)

@contextmanager
def get_db_connection():
    """Context manager for database connections"""
    conn = pyodbc.connect(CONNECTION_STRING)
    try:
        yield conn
    finally:
        conn.close()

def _insert_id(cursor, sql: str, *params) -> int:
    """Run one INSERT and return the identity it created.

    SCOPE_IDENTITY() in the same batch, unlike a later SELECT @@IDENTITY,
    can't return an id written by a trigger on the table. NOCOUNT keeps the
    INSERT's row count from being the first result set."""
    cursor.execute(f"SET NOCOUNT ON; {sql}; SELECT CAST(SCOPE_IDENTITY() AS int)", *params)
    return int(cursor.fetchone()[0])

# ==================== PYDANTIC MODELS ====================

# Role Models
class RoleBase(BaseModel):
    RoleName: str
    RedirectURL: Optional[str] = None
    Description: Optional[str] = None
    IsActive: Optional[bool] = True

class RoleCreate(RoleBase):
    pass

class RoleUpdate(BaseModel):
    RoleName: Optional[str] = None
    RedirectURL: Optional[str] = None
    Description: Optional[str] = None
    IsActive: Optional[bool] = None

class Role(RoleBase):
    RoleID: int
    CreatedAt: Optional[datetime] = None

    model_config = {"from_attributes": True}

# AuthorizedUser Models (Updated with RoleID)
class AuthorizedUserBase(BaseModel):
    Email: EmailStr
    FullName: Optional[str] = None
    IsActive: Optional[bool] = True
    RoleID: Optional[int] = None
    HasInformedConsent: Optional[bool] = None

class AuthorizedUserCreate(AuthorizedUserBase):
    pass

class AuthorizedUserUpdate(BaseModel):
    Email: Optional[EmailStr] = None
    FullName: Optional[str] = None
    IsActive: Optional[bool] = None
    LastLogin: Optional[datetime] = None
    RoleID: Optional[int] = None
    HasInformedConsent: Optional[bool] = None

class AuthorizedUser(AuthorizedUserBase):
    UserID: int
    CreatedAt: Optional[datetime] = None
    LastLogin: Optional[datetime] = None

    model_config = {"from_attributes": True}

# AuthorizedUser with Role Details
class AuthorizedUserWithRole(BaseModel):
    UserID: int
    Email: str
    FullName: Optional[str] = None
    IsActive: Optional[bool] = None
    CreatedAt: Optional[datetime] = None
    LastLogin: Optional[datetime] = None
    RoleID: Optional[int] = None
    RoleName: Optional[str] = None
    RedirectURL: Optional[str] = None
    HasInformedConsent: Optional[bool] = None

    model_config = {"from_attributes": True}

# Therapist Models
class TherapistBase(BaseModel):
    TherapistUserName: str

class TherapistCreate(TherapistBase):
    pass

class TherapistUpdate(BaseModel):
    TherapistUserName: Optional[str] = None

class Therapist(TherapistBase):
    Id: int
    CreatedDate: Optional[datetime] = None
    UpdatedDate: Optional[datetime] = None

    model_config = {"from_attributes": True}

# Client Models
class ClientBase(BaseModel):
    TherapistID: int
    Client1FirstName: Optional[str] = None
    Client1UserName: str
    Client1Phone: str
    Client2FirstName: Optional[str] = None
    Client2UserName: str
    Client2Phone: str

class ClientCreate(ClientBase):
    pass

class ClientUpdate(BaseModel):
    TherapistID: Optional[int] = None
    Client1FirstName: Optional[str] = None
    Client1UserName: Optional[str] = None
    Client1Phone: Optional[str] = None
    Client2FirstName: Optional[str] = None
    Client2UserName: Optional[str] = None
    Client2Phone: Optional[str] = None

class Client(ClientBase):
    Id: int
    CreatedDate: Optional[datetime] = None
    UpdatedDate: Optional[datetime] = None

    model_config = {"from_attributes": True}

# Event Models
class EventBase(BaseModel):
    ClientId: int
    IsClient1: bool = False
    IsClient2: bool = False
    Score: int
    IsNeglect: Optional[bool] = False
    IsRepair: Optional[bool] = False
    IsShared: Optional[bool] = False
    IsBid: Optional[bool] = None
    IsSce: Optional[bool] = None
    IsText: bool
    IsAudio: Optional[bool] = None
    IsVideo: Optional[bool] = None
    Affect: Optional[int] = None
    IsSharedDate: Optional[datetime] = None
    EventDate: datetime
    TherapistNotes: Optional[str] = None

class EventCreate(EventBase):
    pass

class EventUpdate(BaseModel):
    ClientId: Optional[int] = None
    IsClient1: Optional[bool] = None
    IsClient2: Optional[bool] = None
    Score: Optional[int] = None
    IsNeglect: Optional[bool] = None
    IsRepair: Optional[bool] = None
    IsShared: Optional[bool] = None
    IsBid: Optional[bool] = None
    IsSce: Optional[bool] = None
    IsText: Optional[bool] = None
    IsAudio: Optional[bool] = None
    IsVideo: Optional[bool] = None
    Affect: Optional[int] = None
    IsSharedDate: Optional[datetime] = None
    EventDate: Optional[datetime] = None
    TherapistNotes: Optional[str] = None

class Event(EventBase):
    Id: int

    model_config = {"from_attributes": True}

# SessionDate Models
class SessionDateBase(BaseModel):
    ClientId: int
    SessionDate: date
    FirstStudySession: bool = False

class SessionDateCreate(SessionDateBase):
    pass

class SessionDateUpdate(BaseModel):
    ClientId: Optional[int] = None
    SessionDate: Optional[date] = None
    FirstStudySession: Optional[bool] = None

class SessionDateModel(SessionDateBase):
    Id: int

    model_config = {"from_attributes": True}

# SafetyAssessment Models
class SafetyAssessmentBase(BaseModel):
    EventId: Optional[int] = None
    ClientId: int
    IsClient1: bool = False
    IsClient2: bool = False
    RiskTier: int
    RiskLabel: str
    HasSuicidalIdeation: bool = False
    HasSelfHarm: bool = False
    HasOtherHarm: bool = False
    HasExtremeAbuse: bool = False
    HasHeatedArgument: bool = False
    HasCrisisLanguage: bool = False
    MentionsSubstanceUse: bool = False
    MentionsWeaponAccess: bool = False
    MentionsChildSafetyConcern: bool = False
    AmbiguousLethalCuriosity: bool = False
    PartnerSharePolicy: str
    TherapistSharePolicy: str
    ShowCrisisBanner: bool = False
    ShowCrisisResources: bool = False
    SuggestedUiFlow: str
    IsUrgentForTherapist: bool = False
    NotesForTherapist: Optional[str] = None
    Explanation: str
    ApiVersion: str = "1.2.0"

class SafetyAssessmentCreate(SafetyAssessmentBase):
    pass

class SafetyAssessmentUpdate(BaseModel):
    EventId: Optional[int] = None
    IsClient1: Optional[bool] = None
    IsClient2: Optional[bool] = None
    RiskTier: Optional[int] = None
    RiskLabel: Optional[str] = None
    HasSuicidalIdeation: Optional[bool] = None
    HasSelfHarm: Optional[bool] = None
    HasOtherHarm: Optional[bool] = None
    HasExtremeAbuse: Optional[bool] = None
    HasHeatedArgument: Optional[bool] = None
    HasCrisisLanguage: Optional[bool] = None
    MentionsSubstanceUse: Optional[bool] = None
    MentionsWeaponAccess: Optional[bool] = None
    MentionsChildSafetyConcern: Optional[bool] = None
    AmbiguousLethalCuriosity: Optional[bool] = None
    PartnerSharePolicy: Optional[str] = None
    TherapistSharePolicy: Optional[str] = None
    ShowCrisisBanner: Optional[bool] = None
    ShowCrisisResources: Optional[bool] = None
    SuggestedUiFlow: Optional[str] = None
    IsUrgentForTherapist: Optional[bool] = None
    NotesForTherapist: Optional[str] = None
    Explanation: Optional[str] = None
    ApiVersion: Optional[str] = None

class SafetyAssessmentAcknowledge(BaseModel):
    TherapistAcknowledgedById: int

class SafetyAssessmentModel(SafetyAssessmentBase):
    Id: int
    TherapistAcknowledgedAt: Optional[datetime] = None
    TherapistAcknowledgedById: Optional[int] = None
    AssessedAt: datetime

    model_config = {"from_attributes": True}

# Study Models
class StudyBase(BaseModel):
    Name: str
    StartDate: date
    Active: Optional[bool] = True
    TherapistCount: Optional[int] = 0
    ClientCount: Optional[int] = 0
    EndDate: Optional[date] = None

class StudyCreate(StudyBase):
    pass

class StudyUpdate(BaseModel):
    Name: Optional[str] = None
    StartDate: Optional[date] = None
    Active: Optional[bool] = None
    TherapistCount: Optional[int] = None
    ClientCount: Optional[int] = None
    EndDate: Optional[date] = None

class Study(StudyBase):
    Id: int
    CreatedDate: Optional[datetime] = None
    UpdatedDate: Optional[datetime] = None

    model_config = {"from_attributes": True}

# Assessment Models
class AssessmentBase(BaseModel):
    AssessmentCode: str
    AssessmentName: str
    Version: Optional[int] = Field(default=1, gt=0)
    IntervalDays: Optional[int] = Field(default=None, gt=0)
    IsEnabled: Optional[bool] = True
    StartDate: Optional[date] = None
    EndDate: Optional[date] = None

class AssessmentCreate(AssessmentBase):
    pass

class AssessmentUpdate(BaseModel):
    AssessmentCode: Optional[str] = None
    AssessmentName: Optional[str] = None
    Version: Optional[int] = Field(default=None, gt=0)
    IntervalDays: Optional[int] = Field(default=None, gt=0)
    IsEnabled: Optional[bool] = None
    StartDate: Optional[date] = None
    EndDate: Optional[date] = None

class Assessment(AssessmentBase):
    Id: int
    DateCreated: Optional[datetime] = None
    DateUpdated: Optional[datetime] = None

    model_config = {"from_attributes": True}

# Study_Assessment Models
class StudyAssessmentBase(BaseModel):
    Study_ID: int
    Assessment_ID: int
    IsEnabled: Optional[bool] = True

class StudyAssessmentCreate(StudyAssessmentBase):
    pass

class StudyAssessmentUpdate(BaseModel):
    Study_ID: Optional[int] = None
    Assessment_ID: Optional[int] = None
    IsEnabled: Optional[bool] = None

class StudyAssessment(StudyAssessmentBase):
    Study_Assessment_ID: int
    DateCreated: Optional[datetime] = None
    DateUpdated: Optional[datetime] = None

    model_config = {"from_attributes": True}

# Study_Questions Models
class StudyQuestionBase(BaseModel):
    Study_Assessment_ID: int
    Question_Text: str
    Question_Order: Optional[int] = None
    Question_Code: Optional[str] = None

class StudyQuestionCreate(StudyQuestionBase):
    pass

class StudyQuestionUpdate(BaseModel):
    Study_Assessment_ID: Optional[int] = None
    Question_Text: Optional[str] = None
    Question_Order: Optional[int] = None
    Question_Code: Optional[str] = None

class StudyQuestion(StudyQuestionBase):
    Study_Question_ID: int
    DateCreated: Optional[datetime] = None
    DateUpdated: Optional[datetime] = None

    model_config = {"from_attributes": True}

# Study_Answers Models
class StudyAnswerBase(BaseModel):
    Study_Question_ID: int
    Study_Assessment_ID: int
    Answer_Text: str
    Answer_Value: Optional[int] = None
    Answer_Order: Optional[int] = None

class StudyAnswerCreate(StudyAnswerBase):
    pass

class StudyAnswerUpdate(BaseModel):
    Study_Question_ID: Optional[int] = None
    Study_Assessment_ID: Optional[int] = None
    Answer_Text: Optional[str] = None
    Answer_Value: Optional[int] = None
    Answer_Order: Optional[int] = None

class StudyAnswer(StudyAnswerBase):
    Study_Answer_ID: int
    DateCreated: Optional[datetime] = None
    DateUpdated: Optional[datetime] = None

    model_config = {"from_attributes": True}

# Assessment_Response Models
class AssessmentResponseBase(BaseModel):
    Client_ID: int
    Assessment_ID: int
    Study_Question_ID: int
    Study_Answer_ID: int
    Answer_Value: Optional[int] = None
    IsClient1: Optional[bool] = None
    IsClient2: Optional[bool] = None

class AssessmentResponseCreate(AssessmentResponseBase):
    pass

class AssessmentResponseUpdate(BaseModel):
    Client_ID: Optional[int] = None
    Assessment_ID: Optional[int] = None
    Study_Question_ID: Optional[int] = None
    Study_Answer_ID: Optional[int] = None
    Answer_Value: Optional[int] = None
    IsClient1: Optional[bool] = None
    IsClient2: Optional[bool] = None

class AssessmentResponse(AssessmentResponseBase):
    Assessment_Response_ID: int
    DateCreated: Optional[datetime] = None
    DateUpdated: Optional[datetime] = None

    model_config = {"from_attributes": True}

# Statistics Models
class ClientStatistics(BaseModel):
    ClientId: int
    TotalEvents: int
    Client1Events: int
    Client2Events: int
    AverageScore: float
    NeglectCount: int
    RepairCount: int
    SharedCount: int
    BidCount: int
    TextCount: int
    AudioCount: int
    VideoCount: int

class TherapistStatistics(BaseModel):
    TherapistId: int
    TotalClients: int
    TotalEvents: int
    AverageScore: float

# Firebase Auth Models
class FirebaseTokenRequest(BaseModel):
    # Accept both "Email" (original) and "email" (mobile convention)
    model_config = ConfigDict(populate_by_name=True)
    Email: EmailStr = Field(alias="email")

class FirebaseTokenResponse(BaseModel):
    CustomToken: str
    UserID: int
    Email: str
    FullName: Optional[str] = None
    RoleID: Optional[int] = None
    RoleName: Optional[str] = None
    RedirectURL: Optional[str] = None

# ==================== HEALTH + ROOT ENDPOINTS ====================

@app.get("/health")
def health_check():
    return {"status": "ok"}

@app.get("/")
def read_root():
    """API root endpoint with available routes"""
    return {
        "message": "Welcome to UCANRR1 API",
        "version": "2.0.0",
        "documentation": "/docs",
        "cors_enabled": True,
        "features": ["Firebase Custom Auth", "Role-Based Authentication", "CRUD Operations", "Statistics"],
        "endpoints": {
            "auth": {
                "firebase_token": "POST /auth/firebase-token"
            },
            "roles": {
                "list": "GET /roles/",
                "create": "POST /roles/",
                "get": "GET /roles/{role_id}",
                "get_by_name": "GET /roles/name/{role_name}",
                "update": "PUT /roles/{role_id}",
                "delete": "DELETE /roles/{role_id}",
                "users": "GET /roles/{role_id}/users"
            },
            "authorized_users": {
                "list": "GET /authorized-users/",
                "list_with_roles": "GET /authorized-users/with-roles",
                "create": "POST /authorized-users/",
                "get": "GET /authorized-users/{user_id}",
                "get_with_role": "GET /authorized-users/{user_id}/with-role",
                "get_by_email": "GET /authorized-users/email/{email}",
                "update": "PUT /authorized-users/{user_id}",
                "update_login": "PUT /authorized-users/{user_id}/last-login",
                "delete": "DELETE /authorized-users/{user_id}"
            },
            "therapists": {
                "list": "GET /therapists/",
                "create": "POST /therapists/",
                "get": "GET /therapists/{therapist_id}",
                "update": "PUT /therapists/{therapist_id}",
                "delete": "DELETE /therapists/{therapist_id}",
                "clients": "GET /therapists/{therapist_id}/clients",
                "statistics": "GET /therapists/{therapist_id}/statistics"
            },
            "clients": {
                "list": "GET /clients/",
                "create": "POST /clients/",
                "get": "GET /clients/{client_id}",
                "update": "PUT /clients/{client_id}",
                "delete": "DELETE /clients/{client_id}",
                "events": "GET /clients/{client_id}/events",
                "statistics": "GET /clients/{client_id}/statistics"
            },
            "events": {
                "list": "GET /events/",
                "create": "POST /events/",
                "get": "GET /events/{event_id}",
                "update": "PUT /events/{event_id}",
                "delete": "DELETE /events/{event_id}"
            },
            "studies": {
                "list": "GET /studies/",
                "create": "POST /studies/",
                "get": "GET /studies/{study_id}",
                "update": "PUT /studies/{study_id}",
                "delete": "DELETE /studies/{study_id}"
            },
            "assessments": {
                "list": "GET /assessments/",
                "create": "POST /assessments/",
                "get": "GET /assessments/{assessment_id}",
                "get_by_code": "GET /assessments/code/{assessment_code}",
                "update": "PUT /assessments/{assessment_id}",
                "delete": "DELETE /assessments/{assessment_id}"
            },
            "study_assessments": {
                "list": "GET /study-assessments/",
                "create": "POST /study-assessments/",
                "get": "GET /study-assessments/{study_assessment_id}",
                "update": "PUT /study-assessments/{study_assessment_id}",
                "delete": "DELETE /study-assessments/{study_assessment_id}"
            },
            "study_questions": {
                "list": "GET /study-questions/",
                "create": "POST /study-questions/",
                "get": "GET /study-questions/{study_question_id}",
                "update": "PUT /study-questions/{study_question_id}",
                "delete": "DELETE /study-questions/{study_question_id}"
            },
            "study_answers": {
                "list": "GET /study-answers/",
                "create": "POST /study-answers/",
                "get": "GET /study-answers/{study_answer_id}",
                "update": "PUT /study-answers/{study_answer_id}",
                "delete": "DELETE /study-answers/{study_answer_id}"
            },
            "assessment_responses": {
                "list": "GET /assessment-responses/",
                "create": "POST /assessment-responses/",
                "get": "GET /assessment-responses/{assessment_response_id}",
                "update": "PUT /assessment-responses/{assessment_response_id}",
                "delete": "DELETE /assessment-responses/{assessment_response_id}"
            }
        }
    }

# ==================== FIREBASE CUSTOM AUTH ====================

@app.post("/auth/firebase-token", response_model=FirebaseTokenResponse)
def get_firebase_token(request: FirebaseTokenRequest):
    """
    Issue a Firebase Custom Token for an authorized email address.

    The client uses the returned CustomToken to sign in via the Firebase SDK
    (signInWithCustomToken). Only emails present in the AuthorizedUsers table
    with IsActive = true are granted a token. LastLogin is updated on success.
    """
    email = request.Email.lower()

    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT au.UserID, au.Email, au.FullName, au.IsActive, au.RoleID, "
            "       r.RoleName, r.RedirectURL "
            "FROM AuthorizedUsers au "
            "LEFT JOIN Roles r ON au.RoleID = r.RoleID "
            "WHERE LOWER(au.Email) = ?",
            email
        )
        row = cursor.fetchone()

        if not row:
            raise HTTPException(status_code=401, detail="Email not authorized")
        if not row.IsActive:
            raise HTTPException(status_code=403, detail="Account is inactive")

        # Create Firebase custom token using the email as the UID
        try:
            custom_token_bytes = firebase_auth.create_custom_token(email)
            custom_token = custom_token_bytes.decode("utf-8") if isinstance(custom_token_bytes, bytes) else custom_token_bytes
        except Exception:
            log_study.exception("Failed to create Firebase custom token")
            raise HTTPException(status_code=500, detail="Sign-in failed. Please try again.")

        # Update LastLogin
        cursor.execute(
            "UPDATE AuthorizedUsers SET LastLogin = GETDATE() WHERE UserID = ?",
            row.UserID
        )
        conn.commit()

        return {
            "CustomToken": custom_token,
            "UserID": row.UserID,
            "Email": row.Email,
            "FullName": row.FullName,
            "RoleID": row.RoleID,
            "RoleName": row.RoleName,
            "RedirectURL": row.RedirectURL,
        }

@app.get("/auth/me")
def auth_me(request: Request):
    """
    Who the signed-in caller is, from their verified token (see api_auth.py):
    the AuthorizedUsers row, their informed-consent flag, and, for a client,
    their own couple record. Replaces /auth/firebase-token for the app, which
    trusted an email without proof, and the app's download of the client list.
    """
    email = getattr(request.state, "auth_email", None)
    if not email:
        raise HTTPException(status_code=401, detail="Please sign in.")

    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT au.UserID, au.Email, au.FullName, au.IsActive, au.RoleID, au.HasInformedConsent, "
            "       r.RoleName, r.RedirectURL "
            "FROM AuthorizedUsers au LEFT JOIN Roles r ON au.RoleID = r.RoleID "
            "WHERE LOWER(au.Email) = ?",
            email,
        )
        user = cursor.fetchone()
        if not user:
            raise HTTPException(status_code=403, detail="Your account is not authorized. Please contact your therapist.")
        if not user.IsActive:
            raise HTTPException(status_code=403, detail="Account is inactive")

        # A couple's usernames are nchar, so trim before comparing.
        cursor.execute(
            "SELECT TOP 1 Id, TherapistID, "
            "       CASE WHEN LOWER(LTRIM(RTRIM(Client1UserName))) = ? THEN 1 ELSE 0 END AS IsClient1 "
            "FROM Client "
            "WHERE LOWER(LTRIM(RTRIM(Client1UserName))) = ? OR LOWER(LTRIM(RTRIM(Client2UserName))) = ? "
            "ORDER BY Id",
            email, email, email,
        )
        client = cursor.fetchone()

        cursor.execute("UPDATE AuthorizedUsers SET LastLogin = GETDATE() WHERE UserID = ?", user.UserID)
        conn.commit()

    return {
        "UserID": user.UserID,
        "Email": user.Email,
        "FullName": user.FullName,
        "RoleID": user.RoleID,
        "RoleName": user.RoleName,
        "RedirectURL": user.RedirectURL,
        "HasInformedConsent": bool(user.HasInformedConsent),
        "Client": None if not client else {
            "Id": client.Id,
            "IsClient1": bool(client.IsClient1),
            "IsClient2": not bool(client.IsClient1),
            "TherapistID": client.TherapistID,
        },
    }

# ==================== ROLES CRUD ====================

@app.post("/roles/", response_model=Role, status_code=status.HTTP_201_CREATED)
def create_role(role: RoleCreate):
    """Create a new role"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        try:
            new_id = _insert_id(
                cursor,
                "INSERT INTO Roles (RoleName, RedirectURL, Description, IsActive, CreatedAt) "
                "VALUES (?, ?, ?, ?, GETDATE())",
                role.RoleName, role.RedirectURL, role.Description, role.IsActive
            )
            conn.commit()
            cursor.execute(
                "SELECT RoleID, RoleName, RedirectURL, Description, IsActive, CreatedAt "
                "FROM Roles WHERE RoleID = ?", new_id
            )
            row = cursor.fetchone()
            return {
                "RoleID": row.RoleID,
                "RoleName": row.RoleName,
                "RedirectURL": row.RedirectURL,
                "Description": row.Description,
                "IsActive": row.IsActive,
                "CreatedAt": row.CreatedAt
            }
        except pyodbc.IntegrityError:
            raise HTTPException(status_code=400, detail="Role name already exists")

@app.get("/roles/", response_model=List[Role])
def read_roles(
    is_active: Optional[bool] = Query(None, description="Filter by active status"),
    skip: int = Query(0, ge=0, description="Number of records to skip"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum number of records to return")
):
    """Get all roles with optional filtering and pagination"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        if is_active is not None:
            cursor.execute(
                "SELECT RoleID, RoleName, RedirectURL, Description, IsActive, CreatedAt "
                "FROM Roles WHERE IsActive = ? ORDER BY RoleID OFFSET ? ROWS FETCH NEXT ? ROWS ONLY",
                is_active, skip, limit
            )
        else:
            cursor.execute(
                "SELECT RoleID, RoleName, RedirectURL, Description, IsActive, CreatedAt "
                "FROM Roles ORDER BY RoleID OFFSET ? ROWS FETCH NEXT ? ROWS ONLY",
                skip, limit
            )

        rows = cursor.fetchall()
        return [
            {
                "RoleID": row.RoleID,
                "RoleName": row.RoleName,
                "RedirectURL": row.RedirectURL,
                "Description": row.Description,
                "IsActive": row.IsActive,
                "CreatedAt": row.CreatedAt
            }
            for row in rows
        ]

@app.get("/roles/{role_id}", response_model=Role)
def read_role(role_id: int):
    """Get a specific role by ID"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT RoleID, RoleName, RedirectURL, Description, IsActive, CreatedAt "
            "FROM Roles WHERE RoleID = ?",
            role_id
        )
        row = cursor.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Role not found")
        return {
            "RoleID": row.RoleID,
            "RoleName": row.RoleName,
            "RedirectURL": row.RedirectURL,
            "Description": row.Description,
            "IsActive": row.IsActive,
            "CreatedAt": row.CreatedAt
        }

@app.get("/roles/name/{role_name}", response_model=Role)
def read_role_by_name(role_name: str):
    """Get a specific role by name"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT RoleID, RoleName, RedirectURL, Description, IsActive, CreatedAt "
            "FROM Roles WHERE RoleName = ?",
            role_name
        )
        row = cursor.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Role not found")
        return {
            "RoleID": row.RoleID,
            "RoleName": row.RoleName,
            "RedirectURL": row.RedirectURL,
            "Description": row.Description,
            "IsActive": row.IsActive,
            "CreatedAt": row.CreatedAt
        }

@app.put("/roles/{role_id}", response_model=Role)
def update_role(role_id: int, role: RoleUpdate):
    """Update a role"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        # Check if exists
        cursor.execute("SELECT * FROM Roles WHERE RoleID = ?", role_id)
        if not cursor.fetchone():
            raise HTTPException(status_code=404, detail="Role not found")

        # Build update query
        updates = []
        params = []

        if role.RoleName is not None:
            updates.append("RoleName = ?")
            params.append(role.RoleName)
        if role.RedirectURL is not None:
            updates.append("RedirectURL = ?")
            params.append(role.RedirectURL)
        if role.Description is not None:
            updates.append("Description = ?")
            params.append(role.Description)
        if role.IsActive is not None:
            updates.append("IsActive = ?")
            params.append(role.IsActive)

        if updates:
            params.append(role_id)
            try:
                cursor.execute(
                    f"UPDATE Roles SET {', '.join(updates)} WHERE RoleID = ?",
                    *params
                )
                conn.commit()
            except pyodbc.IntegrityError:
                raise HTTPException(status_code=400, detail="Role name already exists")

        return read_role(role_id)

@app.delete("/roles/{role_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_role(role_id: int):
    """Delete a role"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        # Check if role is in use
        cursor.execute("SELECT COUNT(*) FROM AuthorizedUsers WHERE RoleID = ?", role_id)
        count = cursor.fetchone()[0]
        if count > 0:
            raise HTTPException(
                status_code=400,
                detail=f"Cannot delete role: {count} user(s) are assigned to this role"
            )

        cursor.execute("DELETE FROM Roles WHERE RoleID = ?", role_id)
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Role not found")
        conn.commit()

@app.get("/roles/{role_id}/users", response_model=List[AuthorizedUser])
def read_role_users(
    role_id: int,
    skip: int = Query(0, ge=0, description="Number of records to skip"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum number of records to return")
):
    """Get all users assigned to a specific role"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        # Verify role exists
        cursor.execute("SELECT RoleID FROM Roles WHERE RoleID = ?", role_id)
        if not cursor.fetchone():
            raise HTTPException(status_code=404, detail="Role not found")

        cursor.execute(
            "SELECT UserID, Email, FullName, IsActive, CreatedAt, LastLogin, RoleID, HasInformedConsent "
            "FROM AuthorizedUsers WHERE RoleID = ? ORDER BY UserID OFFSET ? ROWS FETCH NEXT ? ROWS ONLY",
            role_id, skip, limit
        )
        rows = cursor.fetchall()
        return [
            {
                "UserID": row.UserID,
                "Email": row.Email,
                "FullName": row.FullName,
                "IsActive": row.IsActive,
                "CreatedAt": row.CreatedAt,
                "LastLogin": row.LastLogin,
                "RoleID": row.RoleID,
                "HasInformedConsent": row.HasInformedConsent
            }
            for row in rows
        ]

# ==================== AUTHORIZED USERS CRUD (UPDATED) ====================

@app.post("/authorized-users/", response_model=AuthorizedUser, status_code=status.HTTP_201_CREATED)
def create_authorized_user(user: AuthorizedUserCreate, request: Request):
    """Create a new authorized user. Therapists may add client accounts only."""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        if not authz_is_admin(request):
            cursor.execute("SELECT RoleID FROM Roles WHERE LTRIM(RTRIM(RoleName)) = 'Client'")
            client_role = cursor.fetchone()
            if not client_role or user.RoleID != client_role.RoleID or user.HasInformedConsent:
                authz_deny(request, "non-admin may only create client accounts")
        forget_caller(user.Email)

        # Verify RoleID exists if provided
        if user.RoleID is not None:
            cursor.execute("SELECT RoleID FROM Roles WHERE RoleID = ?", user.RoleID)
            if not cursor.fetchone():
                raise HTTPException(status_code=400, detail="Invalid RoleID: Role not found")

        try:
            new_id = _insert_id(
                cursor,
                "INSERT INTO AuthorizedUsers (Email, FullName, IsActive, CreatedAt, RoleID, HasInformedConsent) "
                "VALUES (?, ?, ?, GETDATE(), ?, ?)",
                user.Email, user.FullName, user.IsActive, user.RoleID, user.HasInformedConsent
            )
            conn.commit()
            cursor.execute(
                "SELECT UserID, Email, FullName, IsActive, CreatedAt, LastLogin, RoleID, HasInformedConsent "
                "FROM AuthorizedUsers WHERE UserID = ?", new_id
            )
            row = cursor.fetchone()
            return {
                "UserID": row.UserID,
                "Email": row.Email,
                "FullName": row.FullName,
                "IsActive": row.IsActive,
                "CreatedAt": row.CreatedAt,
                "LastLogin": row.LastLogin,
                "RoleID": row.RoleID,
                "HasInformedConsent": row.HasInformedConsent
            }
        except pyodbc.IntegrityError:
            raise HTTPException(status_code=400, detail="Email already exists")

@app.get("/authorized-users/", response_model=List[AuthorizedUser])
def read_authorized_users(
    is_active: Optional[bool] = Query(None, description="Filter by active status"),
    role_id: Optional[int] = Query(None, description="Filter by role ID"),
    skip: int = Query(0, ge=0, description="Number of records to skip"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum number of records to return")
):
    """Get all authorized users with optional filtering and pagination"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        query = "SELECT UserID, Email, FullName, IsActive, CreatedAt, LastLogin, RoleID, HasInformedConsent FROM AuthorizedUsers WHERE 1=1"
        params = []

        if is_active is not None:
            query += " AND IsActive = ?"
            params.append(is_active)

        if role_id is not None:
            query += " AND RoleID = ?"
            params.append(role_id)

        query += " ORDER BY UserID OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"
        params.extend([skip, limit])

        cursor.execute(query, *params)
        rows = cursor.fetchall()
        return [
            {
                "UserID": row.UserID,
                "Email": row.Email,
                "FullName": row.FullName,
                "IsActive": row.IsActive,
                "CreatedAt": row.CreatedAt,
                "LastLogin": row.LastLogin,
                "RoleID": row.RoleID,
                "HasInformedConsent": row.HasInformedConsent
            }
            for row in rows
        ]

@app.get("/authorized-users/with-roles", response_model=List[AuthorizedUserWithRole])
def read_authorized_users_with_roles(
    is_active: Optional[bool] = Query(None, description="Filter by active status"),
    role_id: Optional[int] = Query(None, description="Filter by role ID"),
    skip: int = Query(0, ge=0, description="Number of records to skip"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum number of records to return")
):
    """Get all authorized users with their role details"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        query = """
            SELECT u.UserID, u.Email, u.FullName, u.IsActive, u.CreatedAt, u.LastLogin,
                   u.RoleID, r.RoleName, r.RedirectURL, u.HasInformedConsent
            FROM AuthorizedUsers u
            LEFT JOIN Roles r ON u.RoleID = r.RoleID
            WHERE 1=1
        """
        params = []

        if is_active is not None:
            query += " AND u.IsActive = ?"
            params.append(is_active)

        if role_id is not None:
            query += " AND u.RoleID = ?"
            params.append(role_id)

        query += " ORDER BY u.UserID OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"
        params.extend([skip, limit])

        cursor.execute(query, *params)
        rows = cursor.fetchall()
        return [
            {
                "UserID": row[0],
                "Email": row[1],
                "FullName": row[2],
                "IsActive": row[3],
                "CreatedAt": row[4],
                "LastLogin": row[5],
                "RoleID": row[6],
                "RoleName": row[7],
                "RedirectURL": row[8],
                "HasInformedConsent": row[9]
            }
            for row in rows
        ]

@app.get("/authorized-users/{user_id}", response_model=AuthorizedUser)
def read_authorized_user(user_id: int):
    """Get a specific authorized user by ID"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT UserID, Email, FullName, IsActive, CreatedAt, LastLogin, RoleID, HasInformedConsent "
            "FROM AuthorizedUsers WHERE UserID = ?",
            user_id
        )
        row = cursor.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Authorized user not found")
        return {
            "UserID": row.UserID,
            "Email": row.Email,
            "FullName": row.FullName,
            "IsActive": row.IsActive,
            "CreatedAt": row.CreatedAt,
            "LastLogin": row.LastLogin,
            "RoleID": row.RoleID,
            "HasInformedConsent": row.HasInformedConsent
        }

@app.get("/authorized-users/{user_id}/with-role", response_model=AuthorizedUserWithRole)
def read_authorized_user_with_role(user_id: int):
    """Get a specific authorized user with role details"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            """
            SELECT u.UserID, u.Email, u.FullName, u.IsActive, u.CreatedAt, u.LastLogin,
                   u.RoleID, r.RoleName, r.RedirectURL, u.HasInformedConsent
            FROM AuthorizedUsers u
            LEFT JOIN Roles r ON u.RoleID = r.RoleID
            WHERE u.UserID = ?
            """,
            user_id
        )
        row = cursor.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Authorized user not found")
        return {
            "UserID": row[0],
            "Email": row[1],
            "FullName": row[2],
            "IsActive": row[3],
            "CreatedAt": row[4],
            "LastLogin": row[5],
            "RoleID": row[6],
            "RoleName": row[7],
            "RedirectURL": row[8],
            "HasInformedConsent": row[9]
        }

@app.get("/authorized-users/email/{email}", response_model=AuthorizedUserWithRole)
def read_authorized_user_by_email(email: str):
    """Get a specific authorized user by email, with their role's name and
    RedirectURL (default.html sends study roles to that page after login)"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT au.UserID, au.Email, au.FullName, au.IsActive, au.CreatedAt, au.LastLogin, au.RoleID, "
            "       au.HasInformedConsent, r.RoleName, r.RedirectURL "
            "FROM AuthorizedUsers au LEFT JOIN Roles r ON r.RoleID = au.RoleID WHERE au.Email = ?",
            email
        )
        row = cursor.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Authorized user not found")
        return {
            "UserID": row.UserID,
            "Email": row.Email,
            "FullName": row.FullName,
            "IsActive": row.IsActive,
            "CreatedAt": row.CreatedAt,
            "LastLogin": row.LastLogin,
            "RoleID": row.RoleID,
            "RoleName": row.RoleName.strip() if row.RoleName else None,
            "RedirectURL": row.RedirectURL.strip() if row.RedirectURL else None,
            "HasInformedConsent": row.HasInformedConsent
        }

@app.put("/authorized-users/{user_id}", response_model=AuthorizedUser)
def update_authorized_user(user_id: int, user: AuthorizedUserUpdate, request: Request):
    """Update an authorized user. A non-admin may only record their own consent."""
    if not authz_is_admin(request):
        changed = {k for k, v in user.model_dump(exclude_unset=True).items() if v is not None}
        if changed - {"HasInformedConsent"}:
            authz_deny(request, "non-admin may only set HasInformedConsent")
    forget_caller()
    with get_db_connection() as conn:
        cursor = conn.cursor()

        # Check if exists
        cursor.execute("SELECT * FROM AuthorizedUsers WHERE UserID = ?", user_id)
        if not cursor.fetchone():
            raise HTTPException(status_code=404, detail="Authorized user not found")

        # Verify RoleID exists if provided
        if user.RoleID is not None:
            cursor.execute("SELECT RoleID FROM Roles WHERE RoleID = ?", user.RoleID)
            if not cursor.fetchone():
                raise HTTPException(status_code=400, detail="Invalid RoleID: Role not found")

        # Build update query
        updates = []
        params = []

        if user.Email is not None:
            updates.append("Email = ?")
            params.append(user.Email)
        if user.FullName is not None:
            updates.append("FullName = ?")
            params.append(user.FullName)
        if user.IsActive is not None:
            updates.append("IsActive = ?")
            params.append(user.IsActive)
        if user.LastLogin is not None:
            updates.append("LastLogin = ?")
            params.append(user.LastLogin)
        if user.RoleID is not None:
            updates.append("RoleID = ?")
            params.append(user.RoleID)
        if user.HasInformedConsent is not None:
            updates.append("HasInformedConsent = ?")
            params.append(user.HasInformedConsent)

        if updates:
            params.append(user_id)
            try:
                cursor.execute(
                    f"UPDATE AuthorizedUsers SET {', '.join(updates)} WHERE UserID = ?",
                    *params
                )
                conn.commit()
            except pyodbc.IntegrityError:
                raise HTTPException(status_code=400, detail="Email already exists")

        return read_authorized_user(user_id)

@app.put("/authorized-users/{user_id}/last-login", response_model=AuthorizedUser)
def update_last_login(user_id: int):
    """Update the last login timestamp for an authorized user"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        # Check if exists
        cursor.execute("SELECT * FROM AuthorizedUsers WHERE UserID = ?", user_id)
        if not cursor.fetchone():
            raise HTTPException(status_code=404, detail="Authorized user not found")

        cursor.execute(
            "UPDATE AuthorizedUsers SET LastLogin = GETDATE() WHERE UserID = ?",
            user_id
        )
        conn.commit()

        return read_authorized_user(user_id)

@app.delete("/authorized-users/{user_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_authorized_user(user_id: int):
    """Delete an authorized user"""
    forget_caller()
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM AuthorizedUsers WHERE UserID = ?", user_id)
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Authorized user not found")
        conn.commit()

# ==================== THERAPIST CRUD ====================

@app.post("/therapists/", response_model=Therapist, status_code=status.HTTP_201_CREATED)
def create_therapist(therapist: TherapistCreate):
    """Create a new therapist"""
    forget_caller()
    with get_db_connection() as conn:
        cursor = conn.cursor()
        new_id = _insert_id(
            cursor,
            "INSERT INTO Therapist (TherapistUserName, CreatedDate, UpdatedDate) "
            "VALUES (?, GETDATE(), GETDATE())",
            therapist.TherapistUserName
        )
        conn.commit()
        cursor.execute(
            "SELECT Id, TherapistUserName, CreatedDate, UpdatedDate "
            "FROM Therapist WHERE Id = ?", new_id
        )
        row = cursor.fetchone()
        return {
            "Id": row.Id,
            "TherapistUserName": row.TherapistUserName.strip(),
            "CreatedDate": row.CreatedDate,
            "UpdatedDate": row.UpdatedDate
        }

@app.get("/therapists/", response_model=List[Therapist])
def read_therapists(
    skip: int = Query(0, ge=0, description="Number of records to skip"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum number of records to return")
):
    """Get all therapists with pagination"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT Id, TherapistUserName, CreatedDate, UpdatedDate "
            "FROM Therapist ORDER BY Id OFFSET ? ROWS FETCH NEXT ? ROWS ONLY",
            skip, limit
        )
        rows = cursor.fetchall()
        return [
            {
                "Id": row.Id,
                "TherapistUserName": row.TherapistUserName.strip(),
                "CreatedDate": row.CreatedDate,
                "UpdatedDate": row.UpdatedDate
            }
            for row in rows
        ]

@app.get("/therapists/{therapist_id}", response_model=Therapist)
def read_therapist(therapist_id: int):
    """Get a specific therapist by ID"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT Id, TherapistUserName, CreatedDate, UpdatedDate "
            "FROM Therapist WHERE Id = ?",
            therapist_id
        )
        row = cursor.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Therapist not found")
        return {
            "Id": row.Id,
            "TherapistUserName": row.TherapistUserName.strip(),
            "CreatedDate": row.CreatedDate,
            "UpdatedDate": row.UpdatedDate
        }

@app.put("/therapists/{therapist_id}", response_model=Therapist)
def update_therapist(therapist_id: int, therapist: TherapistUpdate):
    """Update a therapist"""
    forget_caller()
    with get_db_connection() as conn:
        cursor = conn.cursor()

        # Check if exists
        cursor.execute("SELECT * FROM Therapist WHERE Id = ?", therapist_id)
        if not cursor.fetchone():
            raise HTTPException(status_code=404, detail="Therapist not found")

        # Build update query
        updates = ["UpdatedDate = GETDATE()"]
        params = []
        if therapist.TherapistUserName is not None:
            updates.append("TherapistUserName = ?")
            params.append(therapist.TherapistUserName)

        params.append(therapist_id)
        cursor.execute(
            f"UPDATE Therapist SET {', '.join(updates)} WHERE Id = ?",
            *params
        )
        conn.commit()

        return read_therapist(therapist_id)

@app.delete("/therapists/{therapist_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_therapist(therapist_id: int):
    """Delete a therapist"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM Therapist WHERE Id = ?", therapist_id)
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Therapist not found")
        conn.commit()

# ==================== CLIENT CRUD ====================

@app.post("/clients/", response_model=Client, status_code=status.HTTP_201_CREATED)
def create_client(client: ClientCreate, request: Request):
    """Create a new client"""
    require_body_access(request, therapist_id=client.TherapistID, reason="couple for another therapist")
    forget_caller()
    with get_db_connection() as conn:
        cursor = conn.cursor()
        new_id = _insert_id(
            cursor,
            "INSERT INTO Client (TherapistID, Client1FirstName, Client1UserName, Client1Phone, "
            "Client2FirstName, Client2UserName, Client2Phone, CreatedDate, UpdatedDate) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, GETDATE(), GETDATE())",
            client.TherapistID, client.Client1FirstName, client.Client1UserName,
            client.Client1Phone, client.Client2FirstName, client.Client2UserName, client.Client2Phone
        )
        conn.commit()
        cursor.execute(
            "SELECT Id, TherapistID, Client1FirstName, Client1UserName, Client1Phone, "
            "Client2FirstName, Client2UserName, Client2Phone, CreatedDate, UpdatedDate FROM Client WHERE Id = ?", new_id
        )
        row = cursor.fetchone()
        return {
            "Id": row.Id,
            "TherapistID": row.TherapistID,
            "Client1FirstName": row.Client1FirstName.strip() if row.Client1FirstName else None,
            "Client1UserName": row.Client1UserName.strip(),
            "Client1Phone": row.Client1Phone.strip(),
            "Client2FirstName": row.Client2FirstName.strip() if row.Client2FirstName else None,
            "Client2UserName": row.Client2UserName.strip(),
            "Client2Phone": row.Client2Phone.strip(),
            "CreatedDate": row.CreatedDate,
            "UpdatedDate": row.UpdatedDate
        }

@app.get("/clients/", response_model=List[Client])
def read_clients(
    therapist_id: Optional[int] = Query(None, description="Filter by therapist ID"),
    skip: int = Query(0, ge=0, description="Number of records to skip"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum number of records to return")
):
    """Get all clients with optional filtering and pagination"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        if therapist_id is not None:
            cursor.execute(
                "SELECT Id, TherapistID, Client1FirstName, Client1UserName, Client1Phone, "
                "Client2FirstName, Client2UserName, Client2Phone, CreatedDate, UpdatedDate "
                "FROM Client WHERE TherapistID = ? ORDER BY Id OFFSET ? ROWS FETCH NEXT ? ROWS ONLY",
                therapist_id, skip, limit
            )
        else:
            cursor.execute(
                "SELECT Id, TherapistID, Client1FirstName, Client1UserName, Client1Phone, "
                "Client2FirstName, Client2UserName, Client2Phone, CreatedDate, UpdatedDate "
                "FROM Client ORDER BY Id OFFSET ? ROWS FETCH NEXT ? ROWS ONLY",
                skip, limit
            )

        rows = cursor.fetchall()
        return [
            {
                "Id": row.Id,
                "TherapistID": row.TherapistID,
                "Client1FirstName": row.Client1FirstName.strip() if row.Client1FirstName else None,
                "Client1UserName": row.Client1UserName.strip(),
                "Client1Phone": row.Client1Phone.strip(),
                "Client2FirstName": row.Client2FirstName.strip() if row.Client2FirstName else None,
                "Client2UserName": row.Client2UserName.strip(),
                "Client2Phone": row.Client2Phone.strip(),
                "CreatedDate": row.CreatedDate,
                "UpdatedDate": row.UpdatedDate
            }
            for row in rows
        ]

@app.get("/clients/{client_id}", response_model=Client)
def read_client(client_id: int):
    """Get a specific client by ID"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT Id, TherapistID, Client1FirstName, Client1UserName, Client1Phone, "
            "Client2FirstName, Client2UserName, Client2Phone, CreatedDate, UpdatedDate FROM Client WHERE Id = ?",
            client_id
        )
        row = cursor.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Client not found")
        return {
            "Id": row.Id,
            "TherapistID": row.TherapistID,
            "Client1FirstName": row.Client1FirstName.strip() if row.Client1FirstName else None,
            "Client1UserName": row.Client1UserName.strip(),
            "Client1Phone": row.Client1Phone.strip(),
            "Client2FirstName": row.Client2FirstName.strip() if row.Client2FirstName else None,
            "Client2UserName": row.Client2UserName.strip(),
            "Client2Phone": row.Client2Phone.strip(),
            "CreatedDate": row.CreatedDate,
            "UpdatedDate": row.UpdatedDate
        }

@app.get("/clients/{client_id}/study-status")
def read_client_study_status(client_id: int):
    """Whether the couple is in the feasibility study, and since when. The
    dashboard uses it to say that study-period safety flags go to the
    escalation clinician (protocol §8.2) instead of showing them."""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT Study_Start_At FROM dbo.vw_Study_Couple WHERE ClientId = ?", client_id)
        row = cursor.fetchone()
        # When the couple consented: the later partner's consent. Kept out of
        # the way of the safety display above if the view isn't there yet.
        consent_at = None
        if row is not None:
            try:
                cursor.execute("SELECT Couple_Consent_At FROM dbo.vw_Study_Couple_Consent WHERE ClientId = ?", client_id)
                c = cursor.fetchone()
                consent_at = c.Couple_Consent_At if c else None
            except pyodbc.Error:
                log_study.exception("study-status: dbo.vw_Study_Couple_Consent unavailable "
                              "(run sql/study_patch_2026-11-27_couple_consent.sql)")
    return {"clientId": client_id, "inStudy": row is not None,
            "studyStartAt": row.Study_Start_At if row else None,
            "coupleConsentAt": consent_at,
            # The events endpoints send each partner only their own events and
            # the other partner's shared ones (see _study_partner_view). The app
            # uses this to drop unshared partner rows it saved before.
            "partnerSharedOnly": row is not None}

class StudyEntryIn(BaseModel):
    # IsClient1 and RiskTier are still accepted so the current app keeps
    # working, but neither is trusted: the partner comes from the signed-in
    # caller and the tier from the saved safety assessment (see below).
    IsClient1: Optional[bool] = None
    EventId: int
    EntryCreatedAt: datetime
    EntryText: str = Field(min_length=1, max_length=50000)
    RiskTier: Optional[int] = Field(default=None, ge=1, le=5)
    # The SafetyAssessment row the app saved for this entry before the event
    # existed. The API links it to the event here, so the study never depends
    # on the app's separate linkEvent call having happened first.
    SafetyAssessmentId: Optional[int] = None


def _caller_partner(request: Request, cursor, client_id: int) -> Optional[int]:
    """1 or 2 when the signed-in caller is that partner of this couple, else None."""
    email = getattr(request.state, "auth_email", None)
    if not email:
        return None
    cursor.execute(
        "SELECT CASE WHEN LOWER(LTRIM(RTRIM(Client1UserName))) = ? THEN 1 "
        "            WHEN LOWER(LTRIM(RTRIM(Client2UserName))) = ? THEN 2 END AS Partner "
        "FROM Client WHERE Id = ?", email, email, client_id)
    row = cursor.fetchone()
    return int(row.Partner) if row and row.Partner is not None else None


# Consent B1: in a study couple each partner sees only their own events and
# the events the other partner chose to share (IsShared). Scores, affect and
# flags of unshared events are never sent to the other partner's device.
# Applies to every event of a study couple, including events from before the
# study started, and keeps applying after withdrawal (dbo.vw_Study_Couple
# keeps a couple listed once its links are deleted). Therapists and admins
# are not partners, so they still see every event.
_OWN_OR_SHARED = {1: "(IsClient1 = 1 OR IsShared = 1)", 2: "(IsClient2 = 1 OR IsShared = 1)"}

def _study_partner_view(request: Request, cursor, client_id: int) -> Optional[int]:
    """1 or 2 when the caller is that partner of a study couple, so the other
    partner's unshared events must be left out; None when nothing is hidden."""
    me = _caller_partner(request, cursor, client_id)
    if me is None:
        return None
    try:
        cursor.execute("SELECT 1 FROM dbo.vw_Study_Couple WHERE ClientId = ?", client_id)
        return me if cursor.fetchone() else None
    except pyodbc.Error:
        # Fail closed: hiding a partner's unshared scores from a non-study
        # couple is harmless; showing them to a study couple is not.
        log_study.exception("partner view: dbo.vw_Study_Couple unavailable; hiding unshared partner events")
        return me

def _hidden_from(me: Optional[int], is_client1, is_client2, is_shared) -> bool:
    """True when partner `me` of a study couple may not see this event."""
    if me is None:
        return False
    own = bool(is_client1) if me == 1 else bool(is_client2)
    return not (own or bool(is_shared))

@app.post("/clients/{client_id}/study-entries")
def ingest_study_entry(client_id: int, entry: StudyEntryIn, request: Request):
    """The app sends a journal entry here after saving its event, only while
    the couple is in the feasibility study. The study database adds it to the
    partner's participant record; it keeps the words only with that partner's
    B3 permission, and skips entries before enrollment, while paused, after
    withdrawal or after the study closed (the status says which).

    Trust rules:
    - Partner: the signed-in caller's own partner slot on this couple, which
      must match the event's. The body's IsClient1 is ignored.
    - Safety tier: from the saved SafetyAssessment, never from the body.
      The app names its assessment (SafetyAssessmentId); it must belong to
      this couple and partner and be unlinked or linked to this event, and
      is linked here. Any other assessment already linked to the event also
      counts; the highest tier wins. A tier in the body can only raise it.
    - No saved assessment: 409 SAFETY_PENDING in enforce, so escalation
      always comes before research. In report mode (app builds that predate
      SafetyAssessmentId) the body's tier is used and the fallback is logged."""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT 1 FROM dbo.vw_Study_Couple WHERE ClientId = ?", client_id)
        if cursor.fetchone() is None:
            return {"status": "NOT_ENROLLED"}

        cursor.execute("SELECT ClientId, IsClient1 FROM Event WHERE Id = ?", entry.EventId)
        ev = cursor.fetchone()
        if ev is None or ev.ClientId != client_id:
            raise HTTPException(status_code=404, detail="Event not found for this client")
        event_partner = 1 if ev.IsClient1 else 2

        caller_partner = _caller_partner(request, cursor, client_id)
        if caller_partner is None:
            # Not one of this couple's partners (or no token in report mode).
            authz_deny(request, "study entry from someone other than the couple's partners")
        elif caller_partner != event_partner:
            # 403 in enforce; in report mode it's logged and the event's own
            # partner is used, as before.
            authz_deny(request, "study entry for the other partner's event")
        partner = event_partner

        tiers = []
        if entry.SafetyAssessmentId is not None:
            cursor.execute("SELECT ClientId, IsClient1, EventId, RiskTier FROM SafetyAssessment WHERE Id = ?",
                           entry.SafetyAssessmentId)
            sa = cursor.fetchone()
            if (sa is None or sa.ClientId != client_id or (1 if sa.IsClient1 else 2) != partner
                    or (sa.EventId is not None and sa.EventId != entry.EventId)):
                raise HTTPException(status_code=409,
                                    detail="SAFETY_MISMATCH: that safety assessment doesn't belong to this entry.")
            if sa.EventId is None:
                cursor.execute("UPDATE SafetyAssessment SET EventId = ? WHERE Id = ? AND EventId IS NULL",
                               entry.EventId, entry.SafetyAssessmentId)
                conn.commit()
            if sa.RiskTier is not None:
                tiers.append(int(sa.RiskTier))

        cursor.execute(
            "SELECT MAX(RiskTier) AS Tier FROM SafetyAssessment "
            "WHERE EventId = ? AND ClientId = ? AND RiskTier IS NOT NULL",
            entry.EventId, client_id)
        row = cursor.fetchone()
        if row and row.Tier is not None:
            tiers.append(int(row.Tier))

    if tiers:
        stored_tier = max(tiers)
        tier = max(stored_tier, entry.RiskTier or 1)
        if entry.RiskTier is not None and entry.RiskTier < stored_tier:
            log_study.warning("study-entries: app sent tier %s below stored tier %s for event %s",
                              entry.RiskTier, stored_tier, entry.EventId)
    elif AUTH_MODE != "enforce" and entry.RiskTier is not None:
        # Older app builds: no SafetyAssessmentId and not yet linked.
        log_study.warning("study-entries: no saved safety assessment for event %s; "
                          "using the app's tier (report mode)", entry.EventId)
        tier = entry.RiskTier
    else:
        raise HTTPException(status_code=409, detail="SAFETY_PENDING: save the safety assessment first, then retry.")

    status_ = study_ingest_entry(f"{client_id}-{partner}", f"event-{entry.EventId}",
                                 entry.EntryCreatedAt, entry.EntryText, tier)
    return {"status": status_, "tier": tier}

class StudyAssessmentResponseIn(BaseModel):
    Assessment_Response_ID: int

@app.post("/clients/{client_id}/study-assessment-responses")
def ingest_study_assessment_response(client_id: int, body: StudyAssessmentResponseIn):
    """The app sends a submitted questionnaire response here after saving it,
    only while the couple is in the feasibility study. Mirrors
    ingest_study_entry: the study database keeps a research-scoped copy,
    separate from the clinical record in Assessment_Response, that can be
    deleted on withdrawal without touching it."""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT 1 FROM dbo.vw_Study_Couple WHERE ClientId = ?", client_id)
        if cursor.fetchone() is None:
            return {"status": "NOT_ENROLLED"}
        cursor.execute(
            "SELECT ar.Client_ID, ar.IsClient1, ar.DateCreated, "
            "a.AssessmentCode, a.AssessmentName, sq.Question_Text, sq.Question_Code, "
            "sa.Answer_Text, ar.Answer_Value "
            "FROM Assessment_Response ar "
            "JOIN Assessment a ON a.Id = ar.Assessment_ID "
            "JOIN Study_Questions sq ON sq.Study_Question_ID = ar.Study_Question_ID "
            "JOIN Study_Answers sa ON sa.Study_Answer_ID = ar.Study_Answer_ID "
            "WHERE ar.Assessment_Response_ID = ?", body.Assessment_Response_ID)
        row = cursor.fetchone()
    if row is None or row.Client_ID != client_id:
        raise HTTPException(status_code=404, detail="Assessment response not found for this client")
    partner = 1 if row.IsClient1 else 2
    status_ = study_ingest_assessment_response(
        f"{client_id}-{partner}", f"assessment_response-{body.Assessment_Response_ID}",
        row.AssessmentCode, row.AssessmentName, row.Question_Text, row.Question_Code,
        row.Answer_Text, row.Answer_Value, row.DateCreated)
    return {"status": status_}

class StudyReminderDeliveryIn(BaseModel):
    IsClient1: bool
    Reminder_Type: Literal["DAILY", "WEEKLY"]
    Event_Type: Literal["FIRED_INFERRED", "TAPPED"]
    Scheduled_At: datetime
    Detected_At: datetime
    Source_Event_ID: str = Field(min_length=1, max_length=128)

@app.post("/clients/{client_id}/study-reminder-deliveries")
def ingest_study_reminder_delivery(client_id: int, body: StudyReminderDeliveryIn, request: Request):
    """The app sends a reminder delivery record here (Attachment G, B2), only
    while the couple is in the feasibility study. Unlike study-entries and
    study-assessment-responses, there's no production table a reminder
    belongs to -- it only ever existed as on-device notification state -- so
    IsClient1 is taken from the app's own session the same way it already is
    for Assessment_Response elsewhere, and Source_Event_ID is just the app's
    own dedup key rather than a row to look up and verify ownership of."""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT 1 FROM dbo.vw_Study_Couple WHERE ClientId = ?", client_id)
        if cursor.fetchone() is None:
            return {"status": "NOT_ENROLLED"}
        caller_partner = _caller_partner(request, cursor, client_id)
    body_partner = 1 if body.IsClient1 else 2
    if caller_partner is None:
        authz_deny(request, "reminder delivery from someone other than the couple's partners")
    elif caller_partner != body_partner:
        authz_deny(request, "reminder delivery for the other partner")   # 403 in enforce
    partner = caller_partner or body_partner
    status_ = study_ingest_reminder_delivery(
        f"{client_id}-{partner}", body.Source_Event_ID, body.Reminder_Type, body.Event_Type,
        body.Scheduled_At, body.Detected_At)
    return {"status": status_}

@app.put("/clients/{client_id}", response_model=Client)
def update_client(client_id: int, client: ClientUpdate, request: Request):
    """Update a client"""
    if client.TherapistID is not None:
        require_body_access(request, therapist_id=client.TherapistID, reason="move couple to another therapist")
    forget_caller()
    with get_db_connection() as conn:
        cursor = conn.cursor()

        cursor.execute("SELECT * FROM Client WHERE Id = ?", client_id)
        if not cursor.fetchone():
            raise HTTPException(status_code=404, detail="Client not found")

        updates = ["UpdatedDate = GETDATE()"]
        params = []
        for field, value in client.model_dump(exclude_unset=True).items():
            if value is not None:
                updates.append(f"{field} = ?")
                params.append(value)

        if len(params) > 0:
            params.append(client_id)
            cursor.execute(
                f"UPDATE Client SET {', '.join(updates)} WHERE Id = ?",
                *params
            )
            conn.commit()

        return read_client(client_id)

@app.delete("/clients/{client_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_client(client_id: int):
    """Delete a client"""
    forget_caller()
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM Client WHERE Id = ?", client_id)
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Client not found")
        conn.commit()

# ==================== EVENT CRUD ====================

@app.post("/events/", response_model=Event, status_code=status.HTTP_201_CREATED)
def create_event(event: EventCreate, request: Request):
    """Create a new event"""
    require_body_access(request, client_id=event.ClientId)
    with get_db_connection() as conn:
        cursor = conn.cursor()
        # A partner can only write events as themselves (therapists and admins
        # aren't partners, so they're unaffected).
        me = _caller_partner(request, cursor, event.ClientId)
        if me is not None:
            if not event.IsClient1 and not event.IsClient2:      # not set: fill in
                event.IsClient1, event.IsClient2 = (me == 1), (me == 2)
            elif (bool(event.IsClient1), bool(event.IsClient2)) != (me == 1, me == 2):
                authz_deny(request, "event written as the other partner")   # 403 in enforce
        new_id = _insert_id(
            cursor,
            "INSERT INTO Event (ClientId, IsClient1, IsClient2, Score, IsNeglect, IsRepair, IsShared, IsBid, IsSce, IsText, "
            "IsAudio, IsVideo, Affect, IsSharedDate, EventDate, TherapistNotes) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            event.ClientId, event.IsClient1, event.IsClient2, event.Score, event.IsNeglect, event.IsRepair, event.IsShared,
            event.IsBid, event.IsSce, event.IsText, event.IsAudio, event.IsVideo,
            event.Affect, event.IsSharedDate, event.EventDate, event.TherapistNotes
        )
        conn.commit()
        return {**event.model_dump(), "Id": new_id}

@app.get("/events/", response_model=List[Event])
def read_events(
    request: Request,
    client_id: Optional[int] = Query(None, description="Filter by client ID"),
    start_date: Optional[datetime] = Query(None, description="Filter events from this date"),
    end_date: Optional[datetime] = Query(None, description="Filter events until this date"),
    skip: int = Query(0, ge=0, description="Number of records to skip"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum number of records to return")
):
    """Get all events with optional filtering and pagination"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        query = """
            SELECT Id, ClientId, IsClient1, IsClient2, Score, IsNeglect, IsRepair, IsShared, IsBid, IsSce, IsText,
            IsAudio, IsVideo, Affect, IsSharedDate, EventDate, TherapistNotes
            FROM Event WHERE 1=1
        """
        params = []

        if client_id is not None:
            query += " AND ClientId = ?"
            params.append(client_id)
            me = _study_partner_view(request, cursor, client_id)
            if me is not None:
                query += " AND " + _OWN_OR_SHARED[me]

        if start_date is not None:
            query += " AND EventDate >= ?"
            params.append(start_date)

        if end_date is not None:
            query += " AND EventDate <= ?"
            params.append(end_date)

        query += " ORDER BY EventDate DESC OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"
        params.extend([skip, limit])

        cursor.execute(query, *params)
        rows = cursor.fetchall()
        return [
            {
                "Id": row.Id,
                "ClientId": row.ClientId,
                "IsClient1": row.IsClient1,
                "IsClient2": row.IsClient2,
                "Score": row.Score,
                "IsNeglect": row.IsNeglect,
                "IsRepair": row.IsRepair,
                "IsShared": row.IsShared,
                "IsBid": row.IsBid,
                "IsSce": row.IsSce,
                "IsText": row.IsText,
                "IsAudio": row.IsAudio,
                "IsVideo": row.IsVideo,
                "Affect": row.Affect,
                "IsSharedDate": row.IsSharedDate,
                "EventDate": row.EventDate,
                "TherapistNotes": row.TherapistNotes
            }
            for row in rows
        ]

@app.get("/events/{event_id}", response_model=Event)
def read_event(event_id: int, request: Request):
    """Get a specific event by ID"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT Id, ClientId, IsClient1, IsClient2, Score, IsNeglect, IsRepair, IsShared, IsBid, IsSce, IsText, "
            "IsAudio, IsVideo, Affect, IsSharedDate, EventDate, TherapistNotes "
            "FROM Event WHERE Id = ?",
            event_id
        )
        row = cursor.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Event not found")
        # The other partner's unshared event: answer as if it didn't exist.
        me = _study_partner_view(request, cursor, row.ClientId)
        if _hidden_from(me, row.IsClient1, row.IsClient2, row.IsShared):
            raise HTTPException(status_code=404, detail="Event not found")
        return {
            "Id": row.Id,
            "ClientId": row.ClientId,
            "IsClient1": row.IsClient1,
            "IsClient2": row.IsClient2,
            "Score": row.Score,
            "IsNeglect": row.IsNeglect,
            "IsRepair": row.IsRepair,
            "IsShared": row.IsShared,
            "IsBid": row.IsBid,
            "IsText": row.IsText,
            "IsAudio": row.IsAudio,
            "IsVideo": row.IsVideo,
            "Affect": row.Affect,
            "IsSharedDate": row.IsSharedDate,
            "EventDate": row.EventDate,
            "TherapistNotes": row.TherapistNotes
        }

@app.put("/events/{event_id}", response_model=Event)
def update_event(event_id: int, event: EventUpdate, request: Request):
    """Update an event"""
    if event.ClientId is not None:
        require_body_access(request, client_id=event.ClientId)
    with get_db_connection() as conn:
        cursor = conn.cursor()

        cursor.execute("SELECT ClientId, IsClient1, IsClient2, IsShared FROM Event WHERE Id = ?", event_id)
        current = cursor.fetchone()
        if not current:
            raise HTTPException(status_code=404, detail="Event not found")
        # A study partner can't read the other partner's unshared event, so
        # they can't change it either (the app only updates shared ones).
        me = _study_partner_view(request, cursor, current.ClientId)
        if _hidden_from(me, current.IsClient1, current.IsClient2, current.IsShared):
            raise HTTPException(status_code=404, detail="Event not found")

        updates = []
        params = []
        for field, value in event.model_dump(exclude_unset=True).items():
            updates.append(f"{field} = ?")
            params.append(value)

        if updates:
            params.append(event_id)
            cursor.execute(
                f"UPDATE Event SET {', '.join(updates)} WHERE Id = ?",
                *params
            )
            conn.commit()

        return read_event(event_id, request)

@app.delete("/events/{event_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_event(event_id: int):
    """Delete an event"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM Event WHERE Id = ?", event_id)
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Event not found")
        conn.commit()

# ==================== RELATIONSHIP ENDPOINTS ====================

@app.get("/therapists/{therapist_id}/clients", response_model=List[Client])
def read_therapist_clients(
    therapist_id: int,
    skip: int = Query(0, ge=0, description="Number of records to skip"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum number of records to return")
):
    """Get all clients for a specific therapist"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        # Verify therapist exists
        cursor.execute("SELECT Id FROM Therapist WHERE Id = ?", therapist_id)
        if not cursor.fetchone():
            raise HTTPException(status_code=404, detail="Therapist not found")

        cursor.execute(
            "SELECT Id, TherapistID, Client1FirstName, Client1UserName, Client1Phone, "
            "Client2FirstName, Client2UserName, Client2Phone, CreatedDate, UpdatedDate "
            "FROM Client WHERE TherapistID = ? ORDER BY Id OFFSET ? ROWS FETCH NEXT ? ROWS ONLY",
            therapist_id, skip, limit
        )
        rows = cursor.fetchall()
        return [
            {
                "Id": row.Id,
                "TherapistID": row.TherapistID,
                "Client1FirstName": row.Client1FirstName.strip() if row.Client1FirstName else None,
                "Client1UserName": row.Client1UserName.strip(),
                "Client1Phone": row.Client1Phone.strip(),
                "Client2FirstName": row.Client2FirstName.strip() if row.Client2FirstName else None,
                "Client2UserName": row.Client2UserName.strip(),
                "Client2Phone": row.Client2Phone.strip(),
                "CreatedDate": row.CreatedDate,
                "UpdatedDate": row.UpdatedDate
            }
            for row in rows
        ]

@app.get("/clients/{client_id}/events", response_model=List[Event])
def read_client_events(
    client_id: int,
    request: Request,
    start_date: Optional[datetime] = Query(None, description="Filter events from this date"),
    end_date: Optional[datetime] = Query(None, description="Filter events until this date"),
    skip: int = Query(0, ge=0, description="Number of records to skip"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum number of records to return")
):
    """Get all events for a specific client"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        # Verify client exists
        cursor.execute("SELECT Id FROM Client WHERE Id = ?", client_id)
        if not cursor.fetchone():
            raise HTTPException(status_code=404, detail="Client not found")

        query = """
            SELECT Id, ClientId, IsClient1, IsClient2, Score, IsNeglect, IsRepair, IsShared, IsBid, IsSce, IsText,
            IsAudio, IsVideo, Affect, IsSharedDate, EventDate, TherapistNotes
            FROM Event WHERE ClientId = ?
        """
        params = [client_id]

        me = _study_partner_view(request, cursor, client_id)
        if me is not None:
            query += " AND " + _OWN_OR_SHARED[me]

        if start_date is not None:
            query += " AND EventDate >= ?"
            params.append(start_date)

        if end_date is not None:
            query += " AND EventDate <= ?"
            params.append(end_date)

        query += " ORDER BY EventDate DESC OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"
        params.extend([skip, limit])

        cursor.execute(query, *params)
        rows = cursor.fetchall()
        return [
            {
                "Id": row.Id,
                "ClientId": row.ClientId,
                "IsClient1": row.IsClient1,
                "IsClient2": row.IsClient2,
                "Score": row.Score,
                "IsNeglect": row.IsNeglect,
                "IsRepair": row.IsRepair,
                "IsShared": row.IsShared,
                "IsBid": row.IsBid,
                "IsSce": row.IsSce,
                "IsText": row.IsText,
                "IsAudio": row.IsAudio,
                "IsVideo": row.IsVideo,
                "Affect": row.Affect,
                "IsSharedDate": row.IsSharedDate,
                "EventDate": row.EventDate,
                "TherapistNotes": row.TherapistNotes
            }
            for row in rows
        ]

# ==================== STATISTICS ENDPOINTS ====================

@app.get("/clients/{client_id}/statistics", response_model=ClientStatistics)
def get_client_statistics(client_id: int):
    """Get statistics for a specific client"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        # Verify client exists
        cursor.execute("SELECT Id FROM Client WHERE Id = ?", client_id)
        if not cursor.fetchone():
            raise HTTPException(status_code=404, detail="Client not found")

        cursor.execute("""
            SELECT
                COUNT(*) as TotalEvents,
                SUM(CASE WHEN IsClient1 = 1 THEN 1 ELSE 0 END) as Client1Events,
                SUM(CASE WHEN IsClient2 = 1 THEN 1 ELSE 0 END) as Client2Events,
                AVG(CAST(Score AS FLOAT)) as AverageScore,
                SUM(CASE WHEN IsNeglect = 1 THEN 1 ELSE 0 END) as NeglectCount,
                SUM(CASE WHEN IsRepair = 1 THEN 1 ELSE 0 END) as RepairCount,
                SUM(CASE WHEN IsShared = 1 THEN 1 ELSE 0 END) as SharedCount,
                SUM(CASE WHEN IsBid = 1 THEN 1 ELSE 0 END) as BidCount,
                SUM(CASE WHEN IsText = 1 THEN 1 ELSE 0 END) as TextCount,
                SUM(CASE WHEN IsAudio = 1 THEN 1 ELSE 0 END) as AudioCount,
                SUM(CASE WHEN IsVideo = 1 THEN 1 ELSE 0 END) as VideoCount
            FROM Event
            WHERE ClientId = ?
        """, client_id)

        row = cursor.fetchone()
        return {
            "ClientId": client_id,
            "TotalEvents": row[0] or 0,
            "Client1Events": row[1] or 0,
            "Client2Events": row[2] or 0,
            "AverageScore": round(row[3], 2) if row[3] else 0.0,
            "NeglectCount": row[4] or 0,
            "RepairCount": row[5] or 0,
            "SharedCount": row[6] or 0,
            "BidCount": row[7] or 0,
            "TextCount": row[8] or 0,
            "AudioCount": row[9] or 0,
            "VideoCount": row[10] or 0
        }

@app.get("/therapists/{therapist_id}/statistics", response_model=TherapistStatistics)
def get_therapist_statistics(therapist_id: int):
    """Get statistics for a specific therapist"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        # Verify therapist exists
        cursor.execute("SELECT Id FROM Therapist WHERE Id = ?", therapist_id)
        if not cursor.fetchone():
            raise HTTPException(status_code=404, detail="Therapist not found")

        # Get client count
        cursor.execute("SELECT COUNT(*) FROM Client WHERE TherapistID = ?", therapist_id)
        total_clients = cursor.fetchone()[0]

        # Get event statistics
        cursor.execute("""
            SELECT
                COUNT(*) as TotalEvents,
                AVG(CAST(Score AS FLOAT)) as AverageScore
            FROM Event e
            INNER JOIN Client c ON e.ClientId = c.Id
            WHERE c.TherapistID = ?
        """, therapist_id)

        row = cursor.fetchone()
        return {
            "TherapistId": therapist_id,
            "TotalClients": total_clients or 0,
            "TotalEvents": row[0] or 0,
            "AverageScore": round(row[1], 2) if row[1] else 0.0
        }

# ==================== SESSION DATE CRUD ====================

def _as_date(value) -> Optional[date]:
    if value is None or isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, datetime):
        return value.date()
    return date.fromisoformat(str(value)[:10])

def _fmt_day(d: date) -> str:
    return f"{d.strftime('%b')} {d.day}, {d.year}"

def _require_valid_first_session(cursor, client_id: int, session_day) -> None:
    """A first study session needs a couple that has consented to the study,
    on or after both the study start and the couple's consent: the later
    partner's (vw_Study_Couple_Consent, sql/study_patch_2026-11-27). Couples
    aren't linked to a Study row, so the study start is the earliest
    Study.StartDate."""
    session_day = _as_date(session_day)
    cursor.execute("SELECT Couple_Consent_At FROM dbo.vw_Study_Couple_Consent WHERE ClientId = ?", client_id)
    couple = cursor.fetchone()
    if couple is None or couple.Couple_Consent_At is None:
        raise HTTPException(
            status_code=400,
            detail="This couple hasn't consented to the study yet. A first study session can only be "
                   "marked after both partners have given research consent and the couple is enrolled."
        )
    cursor.execute("SELECT MIN(StartDate) AS StartDate FROM Study")
    row = cursor.fetchone()
    study_start = _as_date(row.StartDate) if row else None
    if study_start is not None and session_day is not None and session_day < study_start:
        raise HTTPException(
            status_code=400,
            detail=f"The first study session must be on or after the study start date "
                   f"({_fmt_day(study_start)})."
        )
    consented = _as_date(couple.Couple_Consent_At)
    if session_day is not None and session_day < consented:
        raise HTTPException(
            status_code=400,
            detail=f"The first study session must be on or after the date this couple "
                   f"consented to the study ({_fmt_day(consented)})."
        )

@app.post("/session-dates/", response_model=SessionDateModel, status_code=status.HTTP_201_CREATED)
def create_session_date(session_date: SessionDateCreate, request: Request):
    """Create a new session date"""
    require_body_access(request, client_id=session_date.ClientId)
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT Id FROM Client WHERE Id = ?", session_date.ClientId)
        if not cursor.fetchone():
            raise HTTPException(status_code=400, detail="Client not found")
        if session_date.FirstStudySession:
            _require_valid_first_session(cursor, session_date.ClientId, session_date.SessionDate)
            # Only one first study session per couple
            cursor.execute("UPDATE SessionDate SET FirstStudySession = 0 WHERE ClientId = ?", session_date.ClientId)
        new_id = _insert_id(
            cursor,
            "INSERT INTO SessionDate (ClientId, SessionDate, FirstStudySession) VALUES (?, ?, ?)",
            session_date.ClientId, session_date.SessionDate, session_date.FirstStudySession
        )
        conn.commit()
        return {**session_date.model_dump(), "Id": new_id}

@app.get("/session-dates/", response_model=List[SessionDateModel])
def read_session_dates(
    client_id: Optional[int] = Query(None, description="Filter by client ID"),
    start_date: Optional[date] = Query(None, description="Filter session dates from this date"),
    end_date: Optional[date] = Query(None, description="Filter session dates until this date"),
    skip: int = Query(0, ge=0, description="Number of records to skip"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum number of records to return"),
    request: Request = None
):
    """Get all session dates with optional filtering and pagination"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        query = "SELECT Id, ClientId, SessionDate, FirstStudySession FROM SessionDate WHERE 1=1"
        params = []

        visible = visible_client_ids(request) if request is not None else None
        if visible is not None:
            if not visible:
                return []
            query += f" AND ClientId IN ({','.join('?' * len(visible))})"
            params.extend(sorted(visible))

        if client_id is not None:
            query += " AND ClientId = ?"
            params.append(client_id)

        if start_date is not None:
            query += " AND SessionDate >= ?"
            params.append(start_date)

        if end_date is not None:
            query += " AND SessionDate <= ?"
            params.append(end_date)

        query += " ORDER BY SessionDate DESC OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"
        params.extend([skip, limit])

        cursor.execute(query, *params)
        rows = cursor.fetchall()
        return [{"Id": row.Id, "ClientId": row.ClientId, "SessionDate": row.SessionDate,
                 "FirstStudySession": bool(row.FirstStudySession)} for row in rows]

@app.get("/session-dates/{session_date_id}", response_model=SessionDateModel)
def read_session_date(session_date_id: int):
    """Get a specific session date by ID"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT Id, ClientId, SessionDate, FirstStudySession FROM SessionDate WHERE Id = ?", session_date_id)
        row = cursor.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Session date not found")
        return {"Id": row.Id, "ClientId": row.ClientId, "SessionDate": row.SessionDate,
                "FirstStudySession": bool(row.FirstStudySession)}

@app.put("/session-dates/{session_date_id}", response_model=SessionDateModel)
def update_session_date(session_date_id: int, session_date: SessionDateUpdate, request: Request):
    """Update a session date"""
    if session_date.ClientId is not None:
        require_body_access(request, client_id=session_date.ClientId)
    with get_db_connection() as conn:
        cursor = conn.cursor()

        cursor.execute("SELECT Id, ClientId, SessionDate, FirstStudySession FROM SessionDate WHERE Id = ?", session_date_id)
        existing = cursor.fetchone()
        if not existing:
            raise HTTPException(status_code=404, detail="Session date not found")

        # Check the date the row will have, also when only its date changes
        owner = session_date.ClientId if session_date.ClientId is not None else existing.ClientId
        will_be_first = (session_date.FirstStudySession if session_date.FirstStudySession is not None
                         else bool(existing.FirstStudySession))
        if will_be_first:
            _require_valid_first_session(
                cursor, owner, session_date.SessionDate or existing.SessionDate)

        if session_date.FirstStudySession:
            # Only one first study session per couple: clear it on the couple's other dates
            cursor.execute(
                "UPDATE SessionDate SET FirstStudySession = 0 WHERE ClientId = ? AND Id <> ?",
                owner, session_date_id
            )

        updates = []
        params = []
        for field, value in session_date.model_dump(exclude_unset=True).items():
            updates.append(f"{field} = ?")
            params.append(value)

        if updates:
            params.append(session_date_id)
            cursor.execute(
                f"UPDATE SessionDate SET {', '.join(updates)} WHERE Id = ?",
                *params
            )
        conn.commit()

        return read_session_date(session_date_id)

@app.delete("/session-dates/{session_date_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_session_date(session_date_id: int):
    """Delete a session date"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM SessionDate WHERE Id = ?", session_date_id)
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Session date not found")
        conn.commit()

# ==================== SAFETY ASSESSMENT CRUD ====================

_SA_COLUMNS = """
    Id, EventId, ClientId, IsClient1, IsClient2, RiskTier, RiskLabel,
    HasSuicidalIdeation, HasSelfHarm, HasOtherHarm, HasExtremeAbuse,
    HasHeatedArgument, HasCrisisLanguage, MentionsSubstanceUse,
    MentionsWeaponAccess, MentionsChildSafetyConcern, AmbiguousLethalCuriosity,
    PartnerSharePolicy, TherapistSharePolicy,
    ShowCrisisBanner, ShowCrisisResources, SuggestedUiFlow,
    IsUrgentForTherapist, NotesForTherapist,
    Explanation, ApiVersion, TherapistAcknowledgedAt, TherapistAcknowledgedById, AssessedAt
"""

# Protocol §8.1: one safety tier set. Stored tiers are 1 Normal, 2 Heated,
# 3 Ambiguous Monitor, 4 Crisis, 5 Extreme Abuse. The safety service answers
# 0–3 (it ranks ambiguous monitor below heated and puts crisis and extreme
# abuse both at 3), and app builds before 2026-10-28 send that number as is,
# so the tier is taken from the label whenever the label is known. The same
# labels convert existing rows in sql/study_patch_2026-10-28_five_tier.sql.
_FIVE_TIER_BY_LABEL = {
    "normal": 1, "heated": 2, "ambiguous_monitor": 3,
    "crisis": 4, "extreme_abuse": 5, "phq9_item9": 4,
}

def _five_tier(risk_tier: Optional[int], risk_label: Optional[str]) -> Optional[int]:
    return _FIVE_TIER_BY_LABEL.get((risk_label or "").strip().lower(), risk_tier)

def _sa_row(row):
    return {
        "Id": row.Id, "EventId": row.EventId, "ClientId": row.ClientId,
        "IsClient1": bool(row.IsClient1), "IsClient2": bool(row.IsClient2),
        "RiskTier": row.RiskTier, "RiskLabel": row.RiskLabel,
        "HasSuicidalIdeation": bool(row.HasSuicidalIdeation),
        "HasSelfHarm": bool(row.HasSelfHarm),
        "HasOtherHarm": bool(row.HasOtherHarm),
        "HasExtremeAbuse": bool(row.HasExtremeAbuse),
        "HasHeatedArgument": bool(row.HasHeatedArgument),
        "HasCrisisLanguage": bool(row.HasCrisisLanguage),
        "MentionsSubstanceUse": bool(row.MentionsSubstanceUse),
        "MentionsWeaponAccess": bool(row.MentionsWeaponAccess),
        "MentionsChildSafetyConcern": bool(row.MentionsChildSafetyConcern),
        "AmbiguousLethalCuriosity": bool(row.AmbiguousLethalCuriosity),
        "PartnerSharePolicy": row.PartnerSharePolicy,
        "TherapistSharePolicy": row.TherapistSharePolicy,
        "ShowCrisisBanner": bool(row.ShowCrisisBanner),
        "ShowCrisisResources": bool(row.ShowCrisisResources),
        "SuggestedUiFlow": row.SuggestedUiFlow,
        "IsUrgentForTherapist": bool(row.IsUrgentForTherapist),
        "NotesForTherapist": row.NotesForTherapist,
        "Explanation": row.Explanation,
        "ApiVersion": row.ApiVersion,
        "TherapistAcknowledgedAt": row.TherapistAcknowledgedAt,
        "TherapistAcknowledgedById": row.TherapistAcknowledgedById,
        "AssessedAt": row.AssessedAt,
    }

@app.post("/safety-assessments/", response_model=SafetyAssessmentModel, status_code=status.HTTP_201_CREATED)
def create_safety_assessment(assessment: SafetyAssessmentCreate, request: Request):
    """Create a new safety assessment"""
    require_body_access(request, client_id=assessment.ClientId)
    with get_db_connection() as conn:
        cursor = conn.cursor()

        cursor.execute("SELECT Id FROM Client WHERE Id = ?", assessment.ClientId)
        if not cursor.fetchone():
            raise HTTPException(status_code=400, detail="Client not found")

        if assessment.EventId is not None:
            cursor.execute("SELECT Id FROM Event WHERE Id = ?", assessment.EventId)
            if not cursor.fetchone():
                raise HTTPException(status_code=400, detail="Event not found")

        new_id = _insert_id(
            cursor,
            """
            INSERT INTO SafetyAssessment (
                EventId, ClientId, IsClient1, IsClient2, RiskTier, RiskLabel,
                HasSuicidalIdeation, HasSelfHarm, HasOtherHarm, HasExtremeAbuse,
                HasHeatedArgument, HasCrisisLanguage, MentionsSubstanceUse,
                MentionsWeaponAccess, MentionsChildSafetyConcern, AmbiguousLethalCuriosity,
                PartnerSharePolicy, TherapistSharePolicy,
                ShowCrisisBanner, ShowCrisisResources, SuggestedUiFlow,
                IsUrgentForTherapist, NotesForTherapist,
                Explanation, ApiVersion
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            assessment.EventId, assessment.ClientId, assessment.IsClient1, assessment.IsClient2,
            _five_tier(assessment.RiskTier, assessment.RiskLabel), assessment.RiskLabel,
            assessment.HasSuicidalIdeation, assessment.HasSelfHarm, assessment.HasOtherHarm, assessment.HasExtremeAbuse,
            assessment.HasHeatedArgument, assessment.HasCrisisLanguage, assessment.MentionsSubstanceUse,
            assessment.MentionsWeaponAccess, assessment.MentionsChildSafetyConcern, assessment.AmbiguousLethalCuriosity,
            assessment.PartnerSharePolicy, assessment.TherapistSharePolicy,
            assessment.ShowCrisisBanner, assessment.ShowCrisisResources, assessment.SuggestedUiFlow,
            assessment.IsUrgentForTherapist, assessment.NotesForTherapist,
            assessment.Explanation, assessment.ApiVersion
        )
        conn.commit()

        cursor.execute(f"SELECT {_SA_COLUMNS} FROM SafetyAssessment WHERE Id = ?", new_id)
        return _sa_row(cursor.fetchone())

# Protocol §8.2, B4 §5: a study couple's safety flags go to the study's
# escalation clinician (study.usp_Get_Escalation_Queue) and never to the
# therapist dashboard. Assessments made from the couple's first research
# consent on are left out of every read here; earlier ones stay visible.
# dbo.vw_Study_Couple comes from sql/study_patch_2026-10-17b_escalation.sql.
_SA_NOT_STUDY_PERIOD = """NOT EXISTS (SELECT 1 FROM dbo.vw_Study_Couple sc
    WHERE sc.ClientId = SafetyAssessment.ClientId AND SafetyAssessment.AssessedAt >= sc.Study_Start_At)"""

def _get_safety_assessment(assessment_id: int, include_study_period: bool):
    with get_db_connection() as conn:
        cursor = conn.cursor()
        query = f"SELECT {_SA_COLUMNS} FROM SafetyAssessment WHERE Id = ?"
        if not include_study_period:
            query += f" AND {_SA_NOT_STUDY_PERIOD}"
        cursor.execute(query, assessment_id)
        row = cursor.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Safety assessment not found")
        return _sa_row(row)

@app.get("/safety-assessments/", response_model=List[SafetyAssessmentModel])
def read_safety_assessments(
    client_id: Optional[int] = Query(None),
    event_id: Optional[int] = Query(None),
    is_urgent: Optional[bool] = Query(None),
    skip: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=1000)
):
    """List safety assessments with optional filters"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        query = f"SELECT {_SA_COLUMNS} FROM SafetyAssessment WHERE {_SA_NOT_STUDY_PERIOD}"
        params = []

        if client_id is not None:
            query += " AND ClientId = ?"
            params.append(client_id)
        if event_id is not None:
            query += " AND EventId = ?"
            params.append(event_id)
        if is_urgent is not None:
            query += " AND IsUrgentForTherapist = ?"
            params.append(is_urgent)

        query += " ORDER BY AssessedAt DESC OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"
        params.extend([skip, limit])

        cursor.execute(query, *params)
        return [_sa_row(row) for row in cursor.fetchall()]

@app.get("/safety-assessments/{assessment_id}", response_model=SafetyAssessmentModel)
def read_safety_assessment(assessment_id: int):
    """Get a specific safety assessment by ID (not a study couple's, from the study period)"""
    return _get_safety_assessment(assessment_id, include_study_period=False)

@app.put("/safety-assessments/{assessment_id}", response_model=SafetyAssessmentModel)
def update_safety_assessment(assessment_id: int, assessment: SafetyAssessmentUpdate, request: Request):
    """Update a safety assessment. A couple's own app may only link the
    assessment to one of the couple's events, once; changing the tier, flags
    or anything else is for therapists and admins."""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        cursor.execute("SELECT Id, RiskLabel, ClientId, EventId FROM SafetyAssessment WHERE Id = ?", assessment_id)
        current = cursor.fetchone()
        if not current:
            raise HTTPException(status_code=404, detail="Safety assessment not found")

        data = assessment.model_dump(exclude_unset=True)

        c = getattr(request.state, "caller", None)
        if c is not None and not (c.is_admin or c.is_therapist):
            if set(data) - {"EventId"}:
                authz_deny(request, "partner changing a safety assessment beyond linking its event")
            elif current.EventId is not None and data.get("EventId") != current.EventId:
                authz_deny(request, "partner relinking a safety assessment to a different event")

        if data.get("EventId") is not None:
            cursor.execute("SELECT ClientId FROM Event WHERE Id = ?", data["EventId"])
            ev = cursor.fetchone()
            if ev is None or ev.ClientId != current.ClientId:
                raise HTTPException(status_code=400, detail="Event not found for this assessment's client")

        # Keep the stored tier on the five-tier scale (see _five_tier).
        if "RiskTier" in data or "RiskLabel" in data:
            label = data.get("RiskLabel", current.RiskLabel)
            tier = _five_tier(data.get("RiskTier"), label)
            if tier is not None:
                data["RiskTier"] = tier

        if data:
            updates = [f"{field} = ?" for field in data]
            params = list(data.values())
            params.append(assessment_id)
            cursor.execute(
                f"UPDATE SafetyAssessment SET {', '.join(updates)} WHERE Id = ?",
                *params
            )
            conn.commit()

        # The app links the event after creating the assessment, so it gets the
        # record back even for a study couple.
        return _get_safety_assessment(assessment_id, include_study_period=True)

@app.put("/safety-assessments/{assessment_id}/acknowledge", response_model=SafetyAssessmentModel)
def acknowledge_safety_assessment(assessment_id: int, body: SafetyAssessmentAcknowledge, request: Request):
    """Mark a safety assessment as acknowledged by a therapist"""
    c = getattr(request.state, "caller", None)
    if c is not None and not (c.is_admin or c.is_therapist):
        authz_deny(request, "only a therapist can acknowledge a safety assessment")   # 403 in enforce
    with get_db_connection() as conn:
        cursor = conn.cursor()

        # A study couple's flags are reviewed by the escalation clinician, not here.
        cursor.execute(f"SELECT Id FROM SafetyAssessment WHERE Id = ? AND {_SA_NOT_STUDY_PERIOD}", assessment_id)
        if not cursor.fetchone():
            raise HTTPException(status_code=404, detail="Safety assessment not found")

        cursor.execute(
            """
            UPDATE SafetyAssessment
            SET TherapistAcknowledgedAt = GETDATE(), TherapistAcknowledgedById = ?
            WHERE Id = ?
            """,
            body.TherapistAcknowledgedById, assessment_id
        )
        conn.commit()

    return read_safety_assessment(assessment_id)

@app.delete("/safety-assessments/{assessment_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_safety_assessment(assessment_id: int):
    """Delete a safety assessment"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM SafetyAssessment WHERE Id = ?", assessment_id)
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Safety assessment not found")
        conn.commit()

# ==================== STUDY CRUD ====================

@app.post("/studies/", response_model=Study, status_code=status.HTTP_201_CREATED)
def create_study(study: StudyCreate):
    """Create a new study"""
    if study.EndDate is not None and study.EndDate < study.StartDate:
        raise HTTPException(status_code=400, detail="EndDate must be on or after StartDate")

    with get_db_connection() as conn:
        cursor = conn.cursor()
        new_id = _insert_id(
            cursor,
            "INSERT INTO Study (Name, StartDate, Active, TherapistCount, ClientCount, EndDate, CreatedDate, UpdatedDate) "
            "VALUES (?, ?, ?, ?, ?, ?, GETDATE(), GETDATE())",
            study.Name, study.StartDate, study.Active, study.TherapistCount, study.ClientCount, study.EndDate
        )
        conn.commit()
        cursor.execute(
            "SELECT Id, Name, StartDate, Active, TherapistCount, ClientCount, EndDate, CreatedDate, UpdatedDate "
            "FROM Study WHERE Id = ?", new_id
        )
        row = cursor.fetchone()
        return {
            "Id": row.Id,
            "Name": row.Name.strip(),
            "StartDate": row.StartDate,
            "Active": row.Active,
            "TherapistCount": row.TherapistCount,
            "ClientCount": row.ClientCount,
            "EndDate": row.EndDate,
            "CreatedDate": row.CreatedDate,
            "UpdatedDate": row.UpdatedDate
        }

@app.get("/studies/", response_model=List[Study])
def read_studies(
    active: Optional[bool] = Query(None, description="Filter by active status"),
    skip: int = Query(0, ge=0, description="Number of records to skip"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum number of records to return")
):
    """Get all studies with optional filtering and pagination"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        query = "SELECT Id, Name, StartDate, Active, TherapistCount, ClientCount, EndDate, CreatedDate, UpdatedDate FROM Study WHERE 1=1"
        params = []

        if active is not None:
            query += " AND Active = ?"
            params.append(active)

        query += " ORDER BY Id OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"
        params.extend([skip, limit])

        cursor.execute(query, *params)
        rows = cursor.fetchall()
        return [
            {
                "Id": row.Id,
                "Name": row.Name.strip(),
                "StartDate": row.StartDate,
                "Active": row.Active,
                "TherapistCount": row.TherapistCount,
                "ClientCount": row.ClientCount,
                "EndDate": row.EndDate,
                "CreatedDate": row.CreatedDate,
                "UpdatedDate": row.UpdatedDate
            }
            for row in rows
        ]

@app.get("/studies/{study_id}", response_model=Study)
def read_study(study_id: int):
    """Get a specific study by ID"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT Id, Name, StartDate, Active, TherapistCount, ClientCount, EndDate, CreatedDate, UpdatedDate "
            "FROM Study WHERE Id = ?",
            study_id
        )
        row = cursor.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Study not found")
        return {
            "Id": row.Id,
            "Name": row.Name.strip(),
            "StartDate": row.StartDate,
            "Active": row.Active,
            "TherapistCount": row.TherapistCount,
            "ClientCount": row.ClientCount,
            "EndDate": row.EndDate,
            "CreatedDate": row.CreatedDate,
            "UpdatedDate": row.UpdatedDate
        }

@app.put("/studies/{study_id}", response_model=Study)
def update_study(study_id: int, study: StudyUpdate):
    """Update a study"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        cursor.execute("SELECT StartDate, EndDate FROM Study WHERE Id = ?", study_id)
        existing = cursor.fetchone()
        if not existing:
            raise HTTPException(status_code=404, detail="Study not found")

        data = study.model_dump(exclude_unset=True)

        effective_start = data.get("StartDate", existing.StartDate)
        effective_end = data.get("EndDate", existing.EndDate)
        if effective_end is not None and effective_end < effective_start:
            raise HTTPException(status_code=400, detail="EndDate must be on or after StartDate")

        updates = ["UpdatedDate = GETDATE()"]
        params = []
        for field, value in data.items():
            updates.append(f"{field} = ?")
            params.append(value)

        if params:
            params.append(study_id)
            cursor.execute(
                f"UPDATE Study SET {', '.join(updates)} WHERE Id = ?",
                *params
            )
            conn.commit()

        return read_study(study_id)

@app.delete("/studies/{study_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_study(study_id: int):
    """Delete a study"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM Study WHERE Id = ?", study_id)
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Study not found")
        conn.commit()

# ==================== ASSESSMENT CRUD ====================

def _validate_assessment_schedule(interval_days: Optional[int], start_date: Optional[date], end_date: Optional[date]):
    if interval_days is not None:
        if start_date is not None or end_date is not None:
            raise HTTPException(status_code=400, detail="IntervalDays cannot be combined with StartDate/EndDate")
    elif start_date is None:
        raise HTTPException(status_code=400, detail="Either IntervalDays or StartDate must be provided")

    if start_date is not None and end_date is not None and end_date < start_date:
        raise HTTPException(status_code=400, detail="EndDate must be on or after StartDate")

@app.post("/assessments/", response_model=Assessment, status_code=status.HTTP_201_CREATED)
def create_assessment(assessment: AssessmentCreate):
    """Create a new assessment"""
    _validate_assessment_schedule(assessment.IntervalDays, assessment.StartDate, assessment.EndDate)

    with get_db_connection() as conn:
        cursor = conn.cursor()
        try:
            new_id = _insert_id(
                cursor,
                "INSERT INTO Assessment (AssessmentCode, AssessmentName, Version, IntervalDays, IsEnabled, StartDate, EndDate) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                assessment.AssessmentCode, assessment.AssessmentName, assessment.Version,
                assessment.IntervalDays, assessment.IsEnabled, assessment.StartDate, assessment.EndDate
            )
            conn.commit()
        except pyodbc.IntegrityError:
            raise HTTPException(status_code=400, detail="Assessment code already exists")

        cursor.execute(
            "SELECT Id, AssessmentCode, AssessmentName, Version, IntervalDays, IsEnabled, StartDate, EndDate, DateCreated, DateUpdated "
            "FROM Assessment WHERE Id = ?", new_id
        )
        row = cursor.fetchone()
        return {
            "Id": row.Id,
            "AssessmentCode": row.AssessmentCode,
            "AssessmentName": row.AssessmentName,
            "Version": row.Version,
            "IntervalDays": row.IntervalDays,
            "IsEnabled": row.IsEnabled,
            "StartDate": row.StartDate,
            "EndDate": row.EndDate,
            "DateCreated": row.DateCreated,
            "DateUpdated": row.DateUpdated
        }

@app.get("/assessments/", response_model=List[Assessment])
def read_assessments(
    is_enabled: Optional[bool] = Query(None, description="Filter by enabled status"),
    skip: int = Query(0, ge=0, description="Number of records to skip"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum number of records to return")
):
    """Get all assessments with optional filtering and pagination"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        query = "SELECT Id, AssessmentCode, AssessmentName, Version, IntervalDays, IsEnabled, StartDate, EndDate, DateCreated, DateUpdated FROM Assessment WHERE 1=1"
        params = []

        if is_enabled is not None:
            query += " AND IsEnabled = ?"
            params.append(is_enabled)

        query += " ORDER BY Id OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"
        params.extend([skip, limit])

        cursor.execute(query, *params)
        rows = cursor.fetchall()
        return [
            {
                "Id": row.Id,
                "AssessmentCode": row.AssessmentCode,
                "AssessmentName": row.AssessmentName,
                "Version": row.Version,
                "IntervalDays": row.IntervalDays,
                "IsEnabled": row.IsEnabled,
                "StartDate": row.StartDate,
                "EndDate": row.EndDate,
                "DateCreated": row.DateCreated,
                "DateUpdated": row.DateUpdated
            }
            for row in rows
        ]

@app.get("/assessments/{assessment_id}", response_model=Assessment)
def read_assessment(assessment_id: int):
    """Get a specific assessment by ID"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT Id, AssessmentCode, AssessmentName, Version, IntervalDays, IsEnabled, StartDate, EndDate, DateCreated, DateUpdated "
            "FROM Assessment WHERE Id = ?",
            assessment_id
        )
        row = cursor.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Assessment not found")
        return {
            "Id": row.Id,
            "AssessmentCode": row.AssessmentCode,
            "AssessmentName": row.AssessmentName,
            "Version": row.Version,
            "IntervalDays": row.IntervalDays,
            "IsEnabled": row.IsEnabled,
            "StartDate": row.StartDate,
            "EndDate": row.EndDate,
            "DateCreated": row.DateCreated,
            "DateUpdated": row.DateUpdated
        }

@app.get("/assessments/code/{assessment_code}", response_model=Assessment)
def read_assessment_by_code(assessment_code: str):
    """Get a specific assessment by its code"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT Id, AssessmentCode, AssessmentName, Version, IntervalDays, IsEnabled, StartDate, EndDate, DateCreated, DateUpdated "
            "FROM Assessment WHERE AssessmentCode = ?",
            assessment_code
        )
        row = cursor.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Assessment not found")
        return {
            "Id": row.Id,
            "AssessmentCode": row.AssessmentCode,
            "AssessmentName": row.AssessmentName,
            "Version": row.Version,
            "IntervalDays": row.IntervalDays,
            "IsEnabled": row.IsEnabled,
            "StartDate": row.StartDate,
            "EndDate": row.EndDate,
            "DateCreated": row.DateCreated,
            "DateUpdated": row.DateUpdated
        }

@app.put("/assessments/{assessment_id}", response_model=Assessment)
def update_assessment(assessment_id: int, assessment: AssessmentUpdate):
    """Update an assessment"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        cursor.execute("SELECT IntervalDays, StartDate, EndDate FROM Assessment WHERE Id = ?", assessment_id)
        existing = cursor.fetchone()
        if not existing:
            raise HTTPException(status_code=404, detail="Assessment not found")

        data = assessment.model_dump(exclude_unset=True)

        effective_interval_days = data.get("IntervalDays", existing.IntervalDays)
        effective_start = data.get("StartDate", existing.StartDate)
        effective_end = data.get("EndDate", existing.EndDate)
        _validate_assessment_schedule(effective_interval_days, effective_start, effective_end)

        updates = ["DateUpdated = SYSUTCDATETIME()"]
        params = []
        for field, value in data.items():
            updates.append(f"{field} = ?")
            params.append(value)

        if params:
            params.append(assessment_id)
            try:
                cursor.execute(
                    f"UPDATE Assessment SET {', '.join(updates)} WHERE Id = ?",
                    *params
                )
                conn.commit()
            except pyodbc.IntegrityError:
                raise HTTPException(status_code=400, detail="Assessment code already exists")

        return read_assessment(assessment_id)

@app.delete("/assessments/{assessment_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_assessment(assessment_id: int):
    """Delete an assessment"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM Assessment WHERE Id = ?", assessment_id)
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Assessment not found")
        conn.commit()

# ==================== STUDY_ASSESSMENT CRUD ====================

@app.post("/study-assessments/", response_model=StudyAssessment, status_code=status.HTTP_201_CREATED)
def create_study_assessment(study_assessment: StudyAssessmentCreate):
    """Assign an assessment to a study"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        cursor.execute("SELECT Id FROM Study WHERE Id = ?", study_assessment.Study_ID)
        if not cursor.fetchone():
            raise HTTPException(status_code=400, detail="Study not found")

        cursor.execute("SELECT Id FROM Assessment WHERE Id = ?", study_assessment.Assessment_ID)
        if not cursor.fetchone():
            raise HTTPException(status_code=400, detail="Assessment not found")

        try:
            new_id = _insert_id(
                cursor,
                "INSERT INTO Study_Assessment (Study_ID, Assessment_ID, IsEnabled) VALUES (?, ?, ?)",
                study_assessment.Study_ID, study_assessment.Assessment_ID, study_assessment.IsEnabled
            )
            conn.commit()
        except pyodbc.IntegrityError:
            raise HTTPException(status_code=400, detail="This assessment is already assigned to this study")

        cursor.execute(
            "SELECT Study_Assessment_ID, Study_ID, Assessment_ID, IsEnabled, DateCreated, DateUpdated "
            "FROM Study_Assessment WHERE Study_Assessment_ID = ?", new_id
        )
        row = cursor.fetchone()
        return {
            "Study_Assessment_ID": row.Study_Assessment_ID,
            "Study_ID": row.Study_ID,
            "Assessment_ID": row.Assessment_ID,
            "IsEnabled": row.IsEnabled,
            "DateCreated": row.DateCreated,
            "DateUpdated": row.DateUpdated
        }

@app.get("/study-assessments/", response_model=List[StudyAssessment])
def read_study_assessments(
    study_id: Optional[int] = Query(None, description="Filter by study ID"),
    assessment_id: Optional[int] = Query(None, description="Filter by assessment ID"),
    is_enabled: Optional[bool] = Query(None, description="Filter by enabled status"),
    skip: int = Query(0, ge=0, description="Number of records to skip"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum number of records to return")
):
    """Get all study-assessment assignments with optional filtering and pagination"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        query = "SELECT Study_Assessment_ID, Study_ID, Assessment_ID, IsEnabled, DateCreated, DateUpdated FROM Study_Assessment WHERE 1=1"
        params = []

        if study_id is not None:
            query += " AND Study_ID = ?"
            params.append(study_id)

        if assessment_id is not None:
            query += " AND Assessment_ID = ?"
            params.append(assessment_id)

        if is_enabled is not None:
            query += " AND IsEnabled = ?"
            params.append(is_enabled)

        query += " ORDER BY Study_Assessment_ID OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"
        params.extend([skip, limit])

        cursor.execute(query, *params)
        rows = cursor.fetchall()
        return [
            {
                "Study_Assessment_ID": row.Study_Assessment_ID,
                "Study_ID": row.Study_ID,
                "Assessment_ID": row.Assessment_ID,
                "IsEnabled": row.IsEnabled,
                "DateCreated": row.DateCreated,
                "DateUpdated": row.DateUpdated
            }
            for row in rows
        ]

@app.get("/study-assessments/{study_assessment_id}", response_model=StudyAssessment)
def read_study_assessment(study_assessment_id: int):
    """Get a specific study-assessment assignment by ID"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT Study_Assessment_ID, Study_ID, Assessment_ID, IsEnabled, DateCreated, DateUpdated "
            "FROM Study_Assessment WHERE Study_Assessment_ID = ?",
            study_assessment_id
        )
        row = cursor.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Study-assessment assignment not found")
        return {
            "Study_Assessment_ID": row.Study_Assessment_ID,
            "Study_ID": row.Study_ID,
            "Assessment_ID": row.Assessment_ID,
            "IsEnabled": row.IsEnabled,
            "DateCreated": row.DateCreated,
            "DateUpdated": row.DateUpdated
        }

@app.put("/study-assessments/{study_assessment_id}", response_model=StudyAssessment)
def update_study_assessment(study_assessment_id: int, study_assessment: StudyAssessmentUpdate):
    """Update a study-assessment assignment"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        cursor.execute("SELECT Study_Assessment_ID FROM Study_Assessment WHERE Study_Assessment_ID = ?", study_assessment_id)
        if not cursor.fetchone():
            raise HTTPException(status_code=404, detail="Study-assessment assignment not found")

        data = study_assessment.model_dump(exclude_unset=True)

        if "Study_ID" in data:
            cursor.execute("SELECT Id FROM Study WHERE Id = ?", data["Study_ID"])
            if not cursor.fetchone():
                raise HTTPException(status_code=400, detail="Study not found")

        if "Assessment_ID" in data:
            cursor.execute("SELECT Id FROM Assessment WHERE Id = ?", data["Assessment_ID"])
            if not cursor.fetchone():
                raise HTTPException(status_code=400, detail="Assessment not found")

        updates = ["DateUpdated = SYSUTCDATETIME()"]
        params = []
        for field, value in data.items():
            updates.append(f"{field} = ?")
            params.append(value)

        if params:
            params.append(study_assessment_id)
            try:
                cursor.execute(
                    f"UPDATE Study_Assessment SET {', '.join(updates)} WHERE Study_Assessment_ID = ?",
                    *params
                )
                conn.commit()
            except pyodbc.IntegrityError:
                raise HTTPException(status_code=400, detail="This assessment is already assigned to this study")

        return read_study_assessment(study_assessment_id)

@app.delete("/study-assessments/{study_assessment_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_study_assessment(study_assessment_id: int):
    """Delete a study-assessment assignment"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM Study_Assessment WHERE Study_Assessment_ID = ?", study_assessment_id)
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Study-assessment assignment not found")
        conn.commit()

# ==================== STUDY_QUESTIONS CRUD ====================

@app.post("/study-questions/", response_model=StudyQuestion, status_code=status.HTTP_201_CREATED)
def create_study_question(study_question: StudyQuestionCreate):
    """Create a new study question"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        cursor.execute("SELECT Study_Assessment_ID FROM Study_Assessment WHERE Study_Assessment_ID = ?", study_question.Study_Assessment_ID)
        if not cursor.fetchone():
            raise HTTPException(status_code=400, detail="Study-assessment assignment not found")

        new_id = _insert_id(
            cursor,
            "INSERT INTO Study_Questions (Study_Assessment_ID, Question_Text, Question_Order, Question_Code) "
            "VALUES (?, ?, ?, ?)",
            study_question.Study_Assessment_ID, study_question.Question_Text,
            study_question.Question_Order, study_question.Question_Code
        )
        conn.commit()
        cursor.execute(
            "SELECT Study_Question_ID, Study_Assessment_ID, Question_Text, Question_Order, Question_Code, DateCreated, DateUpdated "
            "FROM Study_Questions WHERE Study_Question_ID = ?", new_id
        )
        row = cursor.fetchone()
        return {
            "Study_Question_ID": row.Study_Question_ID,
            "Study_Assessment_ID": row.Study_Assessment_ID,
            "Question_Text": row.Question_Text,
            "Question_Order": row.Question_Order,
            "Question_Code": row.Question_Code,
            "DateCreated": row.DateCreated,
            "DateUpdated": row.DateUpdated
        }

@app.get("/study-questions/", response_model=List[StudyQuestion])
def read_study_questions(
    study_assessment_id: Optional[int] = Query(None, description="Filter by study-assessment ID"),
    skip: int = Query(0, ge=0, description="Number of records to skip"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum number of records to return")
):
    """Get all study questions with optional filtering and pagination"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        query = "SELECT Study_Question_ID, Study_Assessment_ID, Question_Text, Question_Order, Question_Code, DateCreated, DateUpdated FROM Study_Questions WHERE 1=1"
        params = []

        if study_assessment_id is not None:
            query += " AND Study_Assessment_ID = ?"
            params.append(study_assessment_id)

        query += " ORDER BY Question_Order, Study_Question_ID OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"
        params.extend([skip, limit])

        cursor.execute(query, *params)
        rows = cursor.fetchall()
        return [
            {
                "Study_Question_ID": row.Study_Question_ID,
                "Study_Assessment_ID": row.Study_Assessment_ID,
                "Question_Text": row.Question_Text,
                "Question_Order": row.Question_Order,
                "Question_Code": row.Question_Code,
                "DateCreated": row.DateCreated,
                "DateUpdated": row.DateUpdated
            }
            for row in rows
        ]

@app.get("/study-questions/{study_question_id}", response_model=StudyQuestion)
def read_study_question(study_question_id: int):
    """Get a specific study question by ID"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT Study_Question_ID, Study_Assessment_ID, Question_Text, Question_Order, Question_Code, DateCreated, DateUpdated "
            "FROM Study_Questions WHERE Study_Question_ID = ?",
            study_question_id
        )
        row = cursor.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Study question not found")
        return {
            "Study_Question_ID": row.Study_Question_ID,
            "Study_Assessment_ID": row.Study_Assessment_ID,
            "Question_Text": row.Question_Text,
            "Question_Order": row.Question_Order,
            "Question_Code": row.Question_Code,
            "DateCreated": row.DateCreated,
            "DateUpdated": row.DateUpdated
        }

@app.put("/study-questions/{study_question_id}", response_model=StudyQuestion)
def update_study_question(study_question_id: int, study_question: StudyQuestionUpdate):
    """Update a study question"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        cursor.execute("SELECT Study_Question_ID FROM Study_Questions WHERE Study_Question_ID = ?", study_question_id)
        if not cursor.fetchone():
            raise HTTPException(status_code=404, detail="Study question not found")

        data = study_question.model_dump(exclude_unset=True)

        if "Study_Assessment_ID" in data:
            cursor.execute("SELECT Study_Assessment_ID FROM Study_Assessment WHERE Study_Assessment_ID = ?", data["Study_Assessment_ID"])
            if not cursor.fetchone():
                raise HTTPException(status_code=400, detail="Study-assessment assignment not found")

        updates = ["DateUpdated = SYSUTCDATETIME()"]
        params = []
        for field, value in data.items():
            updates.append(f"{field} = ?")
            params.append(value)

        if params:
            params.append(study_question_id)
            cursor.execute(
                f"UPDATE Study_Questions SET {', '.join(updates)} WHERE Study_Question_ID = ?",
                *params
            )
            conn.commit()

        return read_study_question(study_question_id)

@app.delete("/study-questions/{study_question_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_study_question(study_question_id: int):
    """Delete a study question"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM Study_Questions WHERE Study_Question_ID = ?", study_question_id)
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Study question not found")
        conn.commit()

# ==================== STUDY_ANSWERS CRUD ====================

@app.post("/study-answers/", response_model=StudyAnswer, status_code=status.HTTP_201_CREATED)
def create_study_answer(study_answer: StudyAnswerCreate):
    """Create a new study answer"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        cursor.execute("SELECT Study_Question_ID FROM Study_Questions WHERE Study_Question_ID = ?", study_answer.Study_Question_ID)
        if not cursor.fetchone():
            raise HTTPException(status_code=400, detail="Study question not found")

        cursor.execute("SELECT Study_Assessment_ID FROM Study_Assessment WHERE Study_Assessment_ID = ?", study_answer.Study_Assessment_ID)
        if not cursor.fetchone():
            raise HTTPException(status_code=400, detail="Study-assessment assignment not found")

        new_id = _insert_id(
            cursor,
            "INSERT INTO Study_Answers (Study_Question_ID, Study_Assessment_ID, Answer_Text, Answer_Value, Answer_Order) "
            "VALUES (?, ?, ?, ?, ?)",
            study_answer.Study_Question_ID, study_answer.Study_Assessment_ID, study_answer.Answer_Text,
            study_answer.Answer_Value, study_answer.Answer_Order
        )
        conn.commit()
        cursor.execute(
            "SELECT Study_Answer_ID, Study_Question_ID, Study_Assessment_ID, Answer_Text, Answer_Value, Answer_Order, DateCreated, DateUpdated "
            "FROM Study_Answers WHERE Study_Answer_ID = ?", new_id
        )
        row = cursor.fetchone()
        return {
            "Study_Answer_ID": row.Study_Answer_ID,
            "Study_Question_ID": row.Study_Question_ID,
            "Study_Assessment_ID": row.Study_Assessment_ID,
            "Answer_Text": row.Answer_Text,
            "Answer_Value": row.Answer_Value,
            "Answer_Order": row.Answer_Order,
            "DateCreated": row.DateCreated,
            "DateUpdated": row.DateUpdated
        }

@app.get("/study-answers/", response_model=List[StudyAnswer])
def read_study_answers(
    study_question_id: Optional[int] = Query(None, description="Filter by study question ID"),
    study_assessment_id: Optional[int] = Query(None, description="Filter by study-assessment ID"),
    skip: int = Query(0, ge=0, description="Number of records to skip"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum number of records to return")
):
    """Get all study answers with optional filtering and pagination"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        query = "SELECT Study_Answer_ID, Study_Question_ID, Study_Assessment_ID, Answer_Text, Answer_Value, Answer_Order, DateCreated, DateUpdated FROM Study_Answers WHERE 1=1"
        params = []

        if study_question_id is not None:
            query += " AND Study_Question_ID = ?"
            params.append(study_question_id)

        if study_assessment_id is not None:
            query += " AND Study_Assessment_ID = ?"
            params.append(study_assessment_id)

        query += " ORDER BY Answer_Order, Study_Answer_ID OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"
        params.extend([skip, limit])

        cursor.execute(query, *params)
        rows = cursor.fetchall()
        return [
            {
                "Study_Answer_ID": row.Study_Answer_ID,
                "Study_Question_ID": row.Study_Question_ID,
                "Study_Assessment_ID": row.Study_Assessment_ID,
                "Answer_Text": row.Answer_Text,
                "Answer_Value": row.Answer_Value,
                "Answer_Order": row.Answer_Order,
                "DateCreated": row.DateCreated,
                "DateUpdated": row.DateUpdated
            }
            for row in rows
        ]

@app.get("/study-answers/{study_answer_id}", response_model=StudyAnswer)
def read_study_answer(study_answer_id: int):
    """Get a specific study answer by ID"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT Study_Answer_ID, Study_Question_ID, Study_Assessment_ID, Answer_Text, Answer_Value, Answer_Order, DateCreated, DateUpdated "
            "FROM Study_Answers WHERE Study_Answer_ID = ?",
            study_answer_id
        )
        row = cursor.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Study answer not found")
        return {
            "Study_Answer_ID": row.Study_Answer_ID,
            "Study_Question_ID": row.Study_Question_ID,
            "Study_Assessment_ID": row.Study_Assessment_ID,
            "Answer_Text": row.Answer_Text,
            "Answer_Value": row.Answer_Value,
            "Answer_Order": row.Answer_Order,
            "DateCreated": row.DateCreated,
            "DateUpdated": row.DateUpdated
        }

@app.put("/study-answers/{study_answer_id}", response_model=StudyAnswer)
def update_study_answer(study_answer_id: int, study_answer: StudyAnswerUpdate):
    """Update a study answer"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        cursor.execute("SELECT Study_Answer_ID FROM Study_Answers WHERE Study_Answer_ID = ?", study_answer_id)
        if not cursor.fetchone():
            raise HTTPException(status_code=404, detail="Study answer not found")

        data = study_answer.model_dump(exclude_unset=True)

        if "Study_Question_ID" in data:
            cursor.execute("SELECT Study_Question_ID FROM Study_Questions WHERE Study_Question_ID = ?", data["Study_Question_ID"])
            if not cursor.fetchone():
                raise HTTPException(status_code=400, detail="Study question not found")

        if "Study_Assessment_ID" in data:
            cursor.execute("SELECT Study_Assessment_ID FROM Study_Assessment WHERE Study_Assessment_ID = ?", data["Study_Assessment_ID"])
            if not cursor.fetchone():
                raise HTTPException(status_code=400, detail="Study-assessment assignment not found")

        updates = ["DateUpdated = SYSUTCDATETIME()"]
        params = []
        for field, value in data.items():
            updates.append(f"{field} = ?")
            params.append(value)

        if params:
            params.append(study_answer_id)
            cursor.execute(
                f"UPDATE Study_Answers SET {', '.join(updates)} WHERE Study_Answer_ID = ?",
                *params
            )
            conn.commit()

        return read_study_answer(study_answer_id)

@app.delete("/study-answers/{study_answer_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_study_answer(study_answer_id: int):
    """Delete a study answer"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM Study_Answers WHERE Study_Answer_ID = ?", study_answer_id)
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Study answer not found")
        conn.commit()

# ==================== ASSESSMENT_RESPONSE CRUD ====================

def _validate_assessment_response_fks(cursor, data: dict):
    if "Client_ID" in data:
        cursor.execute("SELECT Id FROM Client WHERE Id = ?", data["Client_ID"])
        if not cursor.fetchone():
            raise HTTPException(status_code=400, detail="Client not found")

    if "Assessment_ID" in data:
        cursor.execute("SELECT Id FROM Assessment WHERE Id = ?", data["Assessment_ID"])
        if not cursor.fetchone():
            raise HTTPException(status_code=400, detail="Assessment not found")

    if "Study_Question_ID" in data:
        cursor.execute("SELECT Study_Question_ID FROM Study_Questions WHERE Study_Question_ID = ?", data["Study_Question_ID"])
        if not cursor.fetchone():
            raise HTTPException(status_code=400, detail="Study question not found")

    if "Study_Answer_ID" in data:
        cursor.execute("SELECT Study_Answer_ID FROM Study_Answers WHERE Study_Answer_ID = ?", data["Study_Answer_ID"])
        if not cursor.fetchone():
            raise HTTPException(status_code=400, detail="Study answer not found")

@app.post("/assessment-responses/", response_model=AssessmentResponse, status_code=status.HTTP_201_CREATED)
def create_assessment_response(response: AssessmentResponseCreate, request: Request):
    """Create a new assessment response"""
    require_body_access(request, client_id=response.Client_ID)
    with get_db_connection() as conn:
        cursor = conn.cursor()

        _validate_assessment_response_fks(cursor, response.model_dump())

        # A partner can only answer as themselves (therapists and admins
        # aren't partners, so they're unaffected) -- same rule as create_event.
        me = _caller_partner(request, cursor, response.Client_ID)
        if me is not None:
            if not response.IsClient1 and not response.IsClient2:   # not set: fill in
                response.IsClient1, response.IsClient2 = (me == 1), (me == 2)
            elif (bool(response.IsClient1), bool(response.IsClient2)) != (me == 1, me == 2):
                authz_deny(request, "assessment answered as the other partner")   # 403 in enforce

        new_id = _insert_id(
            cursor,
            "INSERT INTO Assessment_Response (Client_ID, Assessment_ID, Study_Question_ID, Study_Answer_ID, Answer_Value, IsClient1, IsClient2) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            response.Client_ID, response.Assessment_ID, response.Study_Question_ID,
            response.Study_Answer_ID, response.Answer_Value, response.IsClient1, response.IsClient2
        )
        conn.commit()
        cursor.execute(
            "SELECT Assessment_Response_ID, Client_ID, Assessment_ID, Study_Question_ID, Study_Answer_ID, Answer_Value, IsClient1, IsClient2, DateCreated, DateUpdated "
            "FROM Assessment_Response WHERE Assessment_Response_ID = ?", new_id
        )
        row = cursor.fetchone()
        return {
            "Assessment_Response_ID": row.Assessment_Response_ID,
            "Client_ID": row.Client_ID,
            "Assessment_ID": row.Assessment_ID,
            "Study_Question_ID": row.Study_Question_ID,
            "Study_Answer_ID": row.Study_Answer_ID,
            "Answer_Value": row.Answer_Value,
            "IsClient1": row.IsClient1,
            "IsClient2": row.IsClient2,
            "DateCreated": row.DateCreated,
            "DateUpdated": row.DateUpdated
        }

@app.get("/assessment-responses/", response_model=List[AssessmentResponse])
def read_assessment_responses(
    client_id: Optional[int] = Query(None, description="Filter by client ID"),
    assessment_id: Optional[int] = Query(None, description="Filter by assessment ID"),
    study_question_id: Optional[int] = Query(None, description="Filter by study question ID"),
    skip: int = Query(0, ge=0, description="Number of records to skip"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum number of records to return")
):
    """Get all assessment responses with optional filtering and pagination"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        query = (
            "SELECT Assessment_Response_ID, Client_ID, Assessment_ID, Study_Question_ID, Study_Answer_ID, Answer_Value, IsClient1, IsClient2, DateCreated, DateUpdated "
            "FROM Assessment_Response WHERE 1=1"
        )
        params = []

        if client_id is not None:
            query += " AND Client_ID = ?"
            params.append(client_id)

        if assessment_id is not None:
            query += " AND Assessment_ID = ?"
            params.append(assessment_id)

        if study_question_id is not None:
            query += " AND Study_Question_ID = ?"
            params.append(study_question_id)

        query += " ORDER BY Assessment_Response_ID OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"
        params.extend([skip, limit])

        cursor.execute(query, *params)
        rows = cursor.fetchall()
        return [
            {
                "Assessment_Response_ID": row.Assessment_Response_ID,
                "Client_ID": row.Client_ID,
                "Assessment_ID": row.Assessment_ID,
                "Study_Question_ID": row.Study_Question_ID,
                "Study_Answer_ID": row.Study_Answer_ID,
                "Answer_Value": row.Answer_Value,
                "IsClient1": row.IsClient1,
                "IsClient2": row.IsClient2,
                "DateCreated": row.DateCreated,
                "DateUpdated": row.DateUpdated
            }
            for row in rows
        ]

@app.get("/assessment-responses/{assessment_response_id}", response_model=AssessmentResponse)
def read_assessment_response(assessment_response_id: int):
    """Get a specific assessment response by ID"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT Assessment_Response_ID, Client_ID, Assessment_ID, Study_Question_ID, Study_Answer_ID, Answer_Value, IsClient1, IsClient2, DateCreated, DateUpdated "
            "FROM Assessment_Response WHERE Assessment_Response_ID = ?",
            assessment_response_id
        )
        row = cursor.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Assessment response not found")
        return {
            "Assessment_Response_ID": row.Assessment_Response_ID,
            "Client_ID": row.Client_ID,
            "Assessment_ID": row.Assessment_ID,
            "Study_Question_ID": row.Study_Question_ID,
            "Study_Answer_ID": row.Study_Answer_ID,
            "Answer_Value": row.Answer_Value,
            "IsClient1": row.IsClient1,
            "IsClient2": row.IsClient2,
            "DateCreated": row.DateCreated,
            "DateUpdated": row.DateUpdated
        }

@app.put("/assessment-responses/{assessment_response_id}", response_model=AssessmentResponse)
def update_assessment_response(assessment_response_id: int, response: AssessmentResponseUpdate):
    """Update an assessment response"""
    with get_db_connection() as conn:
        cursor = conn.cursor()

        cursor.execute("SELECT Assessment_Response_ID FROM Assessment_Response WHERE Assessment_Response_ID = ?", assessment_response_id)
        if not cursor.fetchone():
            raise HTTPException(status_code=404, detail="Assessment response not found")

        data = response.model_dump(exclude_unset=True)

        _validate_assessment_response_fks(cursor, data)

        updates = ["DateUpdated = SYSUTCDATETIME()"]
        params = []
        for field, value in data.items():
            updates.append(f"{field} = ?")
            params.append(value)

        if params:
            params.append(assessment_response_id)
            cursor.execute(
                f"UPDATE Assessment_Response SET {', '.join(updates)} WHERE Assessment_Response_ID = ?",
                *params
            )
            conn.commit()

        return read_assessment_response(assessment_response_id)

@app.delete("/assessment-responses/{assessment_response_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_assessment_response(assessment_response_id: int):
    """Delete an assessment response"""
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM Assessment_Response WHERE Assessment_Response_ID = ?", assessment_response_id)
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Assessment response not found")
        conn.commit()
