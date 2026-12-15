# Cube configuration options: https://docs.cube.dev/reference/configuration/config

from cube import config


@config('context_to_groups')
def context_to_groups(context):
    return context.get("securityContext", {}).get("auth", {}).get("groups", [])


@config('query_rewrite')
def query_rewrite(query: dict, ctx: dict) -> dict:
    return query


@config('check_sql_auth')
def check_sql_auth(query: dict, username: str, password: str) -> dict:
    if username == 'admin':
        return {
            'username': 'admin',
            'password': password,
            'securityContext': {
                'auth': {
                    'username': 'admin',
                    'userAttributes': {
                        'canHaveAdmin': True,
                        'city': 'New York'
                    },
                    'groups': ['admin']
                }
            }
        }
    raise Exception("Invalid username or password")
