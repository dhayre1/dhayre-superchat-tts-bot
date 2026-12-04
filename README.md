# SuperChat TTS Alert Bot & Dashboard

Discord Voice Channel TTS + Intro Sound Effect alert bot with a mobile-responsive web dashboard supporting YouTube Live, StreamElements, and Kick.

## Environment Variables (Render)
- DISCORD_TOKEN: Discord Bot Token
- DASHBOARD_PASSWORD: Password for the web dashboard
- YOUTUBE_API_KEY (optional)
- STREAMELEMENTS_JWT (optional)
- KICK_CHANNEL or KICK_CHATROOM_ID (optional)

## Keep-Alive
Ping `/health` every 5 minutes using cron-job.org.
