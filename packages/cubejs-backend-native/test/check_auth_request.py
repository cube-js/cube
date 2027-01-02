from cube import config


@config("check_auth")
def check_auth(req, authorization):
    return {
        "security_context": {
            "method": req.get("method"),
            "body": req.get("body"),
        },
    }
