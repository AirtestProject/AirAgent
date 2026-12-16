from jose import jwt, ExpiredSignatureError
from jose.exceptions import JWTClaimsError, JWTError
from social_core.backends.oauth import BaseOAuth2
from social_core.backends.open_id_connect import OpenIdConnectAuth
from social_core.exceptions import AuthTokenError


class CustomOpenIdConnectAuth(OpenIdConnectAuth, BaseOAuth2):
    name = 'oidc'

    def validate_and_return_id_token(self, id_token, access_token):
        """
        Validates the id_token according to the steps at
        http://openid.net/specs/openid-connect-core-1_0.html#IDTokenValidation.
        """
        client_id, client_secret = self.get_key_and_secret()

        try:
            claims = jwt.decode(
                id_token,
                # rsakey.to_pem().decode('utf-8'),
                client_secret,
                algorithms=self.setting('JWT_ALGORITHMS', self.JWT_ALGORITHMS),
                audience=client_id,
                issuer=self.id_token_issuer(),
                access_token=access_token,
                options=self.setting('JWT_DECODE_OPTIONS', self.JWT_DECODE_OPTIONS),
            )
        except ExpiredSignatureError:
            raise AuthTokenError(self, 'Signature has expired')
        except JWTClaimsError as error:
            raise AuthTokenError(self, str(error))
        except JWTError:
            raise AuthTokenError(self, 'Invalid signature')

        self.validate_claims(claims)

        return claims

    def get_user_details(self, response):
        username_key = self.setting('USERNAME_KEY', self.USERNAME_KEY)
        fullname = response.get('name').strip()
        split_names = fullname.rsplit(None, 1)
        if len(split_names) == 2:
            first_name, last_name = split_names
        else:
            first_name = ''
            last_name = fullname
        return {
            'username': response.get(username_key),
            'email': response.get('email'),
            'fullname': response.get('name'),
            'first_name': first_name,
            'last_name': last_name,
            'groups': response.get('groups'),    # not standardized but widely implemented
        }