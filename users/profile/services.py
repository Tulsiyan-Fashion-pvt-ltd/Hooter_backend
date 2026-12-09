from . import mariadb
from utils.encryption import TokenEncryption



async def get_user_profile(user_id: str, ctx: dict| None = None):
    sql = mariadb.Client(ctx)
    
    user = await sql.fetch.user_details(user_id)
    user_data = {
                'name': TokenEncryption.decrypt_token(user.get('user_name')),
                'number': TokenEncryption.decrypt_token(user.get('phone_number')),
                'email': TokenEncryption.decrypt_token(user.get('user_email')),
                'designation': user.get('user_designation')
                }

    return {'status': 'ok', 'user_data': user_data}