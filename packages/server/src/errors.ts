/** The request itself is malformed (bad scopes). Adapters map this to HTTP 400. */
export class SinvalRequestError extends Error {
  readonly statusCode = 400;
  constructor(message: string) {
    super(message);
    this.name = 'SinvalRequestError';
  }
}

/** The principal may not subscribe to some requested scope. Adapters map this to HTTP 403. */
export class SinvalAuthorizationError extends Error {
  readonly statusCode = 403;
  constructor(readonly deniedScopes: readonly string[]) {
    super(`Not authorized for ${deniedScopes.length} requested scope(s).`);
    this.name = 'SinvalAuthorizationError';
  }
}
