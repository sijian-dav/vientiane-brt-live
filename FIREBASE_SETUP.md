# Firebase Realtime Database setup

1. Create a Firebase project, add a Realtime Database, and enable **Anonymous** sign-in in Authentication.
2. Copy the web app configuration into the `firebaseConfig` object near the top of `app.js`. Firebase web configuration values identify the project; do not put service-account keys or other private credentials in client code.
3. Publish `database.rules.json` as the Realtime Database rules. They allow authenticated reads, restrict writes/deletes to the anonymous report owner (or expired reports), validate report fields, and cap report lifetime at 30 minutes.
4. Host the app over HTTPS. Geolocation and anonymous Firebase authentication require a secure context.
5. Before a public launch, configure Firebase App Check with a web provider and initialize its SDK before enforcing it; also set appropriate Realtime Database quotas/alerts to reduce anonymous-client abuse.

Until valid configuration is supplied, reports remain in `localStorage` on that browser. When configured, active reports sync at `/live_buses` and are cached locally for offline fallback. GPS updates refresh a 15-second activity lease; older reports are hidden. Expired records are removed when a connected client next sees them, so use a scheduled server cleanup if database-side deletion must happen while no clients are online.
