from quart import Blueprint, jsonify, session
from utils.prerequirements import login_required
from users.profile import mariadb
from security_extensions import validate_csrf
from . import services

profile = Blueprint("profile", __name__, url_prefix="/profile")


@profile.get('')
@login_required
async def fetch_user_creds():
    user = session.get('user')
    if user==None:
        return jsonify({'status': 'unauthorised access', 'message': 'no loged in user found'}), 401
        
    try:
        user_data = await services.get_user_profile(user)
        return jsonify({'status': 'ok', 'user_data': user_data}), 200
    except Exception as e:
        return jsonify({'status': 'failed', 'message': 'Failed to get user profile', 'error': e.args[0], 'code': 'ae9f636a'}), 500