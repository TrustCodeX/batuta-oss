import { init } from "@sentry/browser";
import { sanitizedError } from "./errors.mjs";

const { dsn, environment } = window.batutaErrorConfig || {};
if (dsn && environment) {
  init({
    dsn, environment, release: BATUTA_RELEASE,
    sendDefaultPii: false, sendClientReports: false, maxBreadcrumbs: 0,
    integrations: defaults => defaults.filter(item => item.name === "GlobalHandlers"),
    beforeSend: event => sanitizedError(event, environment, BATUTA_RELEASE, location.origin),
  });
}
