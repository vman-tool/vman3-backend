from fastapi import BackgroundTasks

from app.shared.configs.email import send_email
from app.shared.configs.settings import get_settings
from app.users.utils.email_context import FORGOT_PASSWORD, USER_VERIFY_ACCOUNT

settings = get_settings()


def get_context_string(user: dict, context: str) -> str:
    """Per-user signing context for action-link tokens (password reset,
    account verification).

    Derived only from fields already stored on the user record, so no
    separate secret needs to be persisted - and it changes whenever the
    user's password is updated, which naturally invalidates any
    outstanding link for that context.
    """
    return f"{context}{(user.get('password') or '')[-6:]}{user.get('updated_at') or ''}"


async def send_account_verification_email(user: dict, background_tasks: BackgroundTasks):
    from app.shared.configs.security import hash_password
    string_context = get_context_string(user, USER_VERIFY_ACCOUNT)
    token = hash_password(string_context)
    activate_url = f"{settings.FRONTEND_HOST}/auth/account-verify?token={token}&email={user['email']}"
    data = {
        'app_name': settings.APP_NAME,
        "name": user['name'],
        'activate_url': activate_url
    }
    subject = f"Account Verification - {settings.APP_NAME}"
    await send_email(
        recipients=[user['email']],
        subject=subject,
        template_name="user/account-verification.html",
        context=data,
        background_tasks=background_tasks
    )


async def send_account_activation_confirmation_email(user: dict, background_tasks: BackgroundTasks):
    data = {
        'app_name': settings.APP_NAME,
        "name": user['name'],
        'login_url': f'{settings.FRONTEND_HOST}'
    }
    subject = f"Welcome - {settings.APP_NAME}"
    await send_email(
        recipients=[user['email']],
        subject=subject,
        template_name="user/account-verification-confirmation.html",
        context=data,
        background_tasks=background_tasks
    )

async def send_password_reset_email(user: dict, background_tasks: BackgroundTasks):
    from app.shared.configs.security import hash_password
    string_context = get_context_string(user, FORGOT_PASSWORD)
    token = hash_password(string_context)
    reset_url = f"{settings.FRONTEND_HOST}/reset-password?token={token}&email={user['email']}"
    data = {
        'app_name': settings.APP_NAME,
        "name": user['name'],
        'activate_url': reset_url,
    }
    subject = f"Reset Password - {settings.APP_NAME}"
    await send_email(
        recipients=[user['email']],
        subject=subject,
        template_name="user/password-reset.html",
        context=data,
        background_tasks=background_tasks
    )
