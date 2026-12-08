# my_cli_tool/cli.py
import asyncio
import getpass
import typer
from app.users.models.user import User
from app.shared.configs.arangodb import get_arangodb_session
from app.shared.configs.constants import db_collections
from app.shared.configs.security import hash_password, is_password_strong_enough
from app.users.schemas.user import RegisterUserRequest
from app.users.services.user import create_or_update_user_account

app = typer.Typer()
user_app = typer.Typer()
app.add_typer(user_app, name="update-password")
recover_app = typer.Typer()
app.add_typer(recover_app, name="recover-password")

@user_app.callback(invoke_without_command=True)
def details(email: str = typer.Option(..., "--email", "-e", help="User's email")):
    """
    Update user details by email.
    """
    try:

        db = None
        async def get_session():
            async for session in get_arangodb_session():
                db = session
                return db
        db =  asyncio.run(get_session())

        if db is None:
            typer.echo("Failed to get database session")
            return
        
        count = 0
        while count < 3:
            password = getpass.getpass("Enter password: ")
            confirm_password = getpass.getpass("Confirm password: ")

            count += 1
            
            if password == confirm_password:
                break
            else:
                if count == 3:
                    typer.echo("You've tried 3 times and couldn't make it. Please start over.")
                    return
                else:
                    typer.echo("Passwords do not match. Please try again.")
        
        users = asyncio.run(User.get_many(filters={'email': email, "is_active": True, "created_by": None}, db=db))
        if len(users) > 1:
            typer.echo(f"Found multiple active users with email: {email}")
            return

        if len(users) == 0:
            typer.echo(f"No active, self-registered user found with email: {email}")
            typer.echo("If this is an account created by another admin, or one that is "
                       "inactive, use 'vman recover-password' instead.")
            return

        user = users[0]

        user = RegisterUserRequest(
            uuid=user['uuid'],
            name=user['name'],
            email=email,
            password=password,
            confirm_password=confirm_password
        )
        updated_user = asyncio.run(create_or_update_user_account(data=user, db=db))
        
        # Handle response
        if updated_user:
            typer.echo("Details updated successfully!")
            print({
                "name": updated_user["name"],
                "email": updated_user["email"],
                "is_active": updated_user["is_active"]
            })
        else:
            typer.echo("Failed to update user. Please try again")
            return
    except Exception as e:
        typer.echo(f"An error occurred: {str(e)}")

@recover_app.callback(invoke_without_command=True)
def recover_password(email: str = typer.Option(..., "--email", "-e", help="User's email")):
    """
    Emergency password recovery - requires server/SSH access to run this
    inside the backend container. Unlike 'update-password', this matches on
    email alone (no is_active/created_by restriction), so it also covers
    accounts 'update-password' can't reach: deactivated users, or ones
    created by another admin rather than self-registered. Use
    'update-password' first; fall back to this only if that one reports no
    matching user.
    """
    try:
        db = None
        async def get_session():
            async for session in get_arangodb_session():
                db = session
                return db
        db = asyncio.run(get_session())

        if db is None:
            typer.echo("Failed to get database session")
            return

        users = asyncio.run(User.get_many(filters={'email': email}, db=db))
        if len(users) == 0:
            typer.echo(f"No user found with email: {email}")
            return
        if len(users) > 1:
            typer.echo(f"Found multiple users with email: {email} - aborting.")
            return

        user = users[0]
        if not user.get('is_active', True):
            typer.echo(f"Note: {email} is currently inactive. The password will be reset, "
                       "but the account will still need to be reactivated separately before it can log in.")

        count = 0
        password = None
        while count < 3:
            password = getpass.getpass("Enter new password: ")
            confirm_password = getpass.getpass("Confirm password: ")
            count += 1
            if password == confirm_password:
                break
            if count == 3:
                typer.echo("You've tried 3 times and couldn't make it. Please start over.")
                return
            typer.echo("Passwords do not match. Please try again.")

        if not is_password_strong_enough(password):
            typer.echo("Password must be at least 8 characters and include an uppercase letter, "
                       "a lowercase letter, a digit, and a special character.")
            return

        user['password'] = hash_password(password)
        db.collection(db_collections.USERS).update(user)
        typer.echo(f"Password has been reset for {email}.")
    except Exception as e:
        typer.echo(f"An error occurred: {str(e)}")

def main():
    app()

if __name__ == "__main__":
    main()
