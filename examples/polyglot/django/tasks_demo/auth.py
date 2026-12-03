"""Who is making a request. Separate from the views: DRF imports its authentication classes
while loading settings, before the views module has finished importing."""

from dataclasses import dataclass

from rest_framework.authentication import BaseAuthentication

TENANT = "acme"


@dataclass
class DemoUser:
    id: str
    is_authenticated: bool = True


class DemoUserAuthentication(BaseAuthentication):
    """Demo only: trusts an `x-demo-user` header. A real app uses its session or token here."""

    def authenticate(self, request):
        user = request.headers.get("x-demo-user")
        return (DemoUser(user), None) if user else None

    def authenticate_header(self, request):
        return "Demo"
