"""Authentication configuration endpoints (Cognito only)."""
import os

from fastapi import APIRouter, Depends

from app.dependencies.auth import UserInfo, get_current_user

router = APIRouter(prefix="/api/auth", tags=["auth"])


@router.get("/config")
def get_auth_config() -> dict:
    """Return the Cognito configuration the login page needs."""
    return {
        "provider_type": "cognito",
        "user_pool_id": os.getenv("LOOM_COGNITO_USER_POOL_ID", ""),
        "region": os.getenv("LOOM_COGNITO_REGION", os.getenv("AWS_REGION", "us-east-1")),
    }


@router.get("/me")
def get_current_user_info(user: UserInfo = Depends(get_current_user)) -> dict:
    """Return the backend-resolved identity for the current token."""
    return {
        "username": user.username,
        "sub": user.sub,
        "groups": user.groups,
    }
