# Movie News Auto-Post Bot v2 (Advanced)

Roz 1 PM aur 6 PM (IST) par latest movie news (Bollywood + Hollywood + South + OTT)
Gemini se rewrite karke Telegram channel par post karta hai.

## Advanced features
- Smart ranking: trailer / teaser / box office / release date news pehle
- Smart duplicate detection (same story alag source se aaye to skip)
- TMDB: rating, release date, YouTube Trailer button, poster fallback
- AI category tag + non-movie news auto skip + blacklist words
- Multiple channels (CHANNEL_IDS=@ch1,@ch2)
- Weekly "Is Hafte Ki Releases" post (default Friday 9 AM)
- Admin commands on Telegram (/help dekho)
- Settings DB me save (restart ke baad bhi rehti hain)
- Flood-wait retry, Gemini retry, admin ko cycle report, auto DB cleanup

## Setup
1. BotFather se bot banao, bot ko channel me Admin bana do
2. `.env.example` ko `.env` banao aur keys bharo
3. Bot ko /id bhejo, jo ID mile use `ADMIN_IDS` me daalo
4. `pip install -r requirements.txt` aur `python bot.py`

## Admin commands
/status /postnow [n] /preview /pause /resume /settimes /setcount /setlang
/feeds /addfeed /delfeed /blacklist /releases /stats /notify /id

## Render deploy
- GitHub par push karo (`.env` push mat karna), Render -> Web Service (ya Blueprint)
- Env Variables me BOT_TOKEN, CHANNEL_ID, GEMINI_API_KEY, TMDB_API_KEY, ADMIN_IDS, RUN_KEY daalo
- Free plan sleep hota hai: UptimeRobot se URL ko har 5 min ping karo
- Render free disk temporary hota hai: redeploy par news.db reset ho sakta hai (settings/duplicate
  history ud sakti hai). Pakka rakhna ho to paid disk ya MongoDB/Postgres use karo.
- Ek token par sirf ek instance chalao (do instance = Telegram 409 conflict)

## Manual test
`https://YOUR-APP.onrender.com/run?key=RUN_KEY`

## v2.1 changes
- **Post style**: POST_STYLE=buttons (default) = Read More/Trailer/Comments/Share buttons. POST_STYLE=clean = bada poster + chhota caption + hashtags, neeche sirf Telegram ka native "Leave a comment".
- **Comments button ke liye**: bot ko discussion group me *Admin* banao (taaki wo post ki copy dekh sake).
- **Latest news only**: sabse nayi news pehle (MAX_AGE_HOURS=360 = max 15 din purani), bina date wali news skip.
- **💬 Comments button**: har post ke neeche. Iske liye channel se *Discussion group* link karo
  (Channel Settings -> Discussion). Group link na ho to button nahi lagta.
- **Auto post**: har ghante (POST_EVERY_HOURS=1) + restart ke baad catch-up post.
  Render free plan par bot khud ko har 10 min ping karta hai (RENDER_EXTERNAL_URL auto milta hai).
  Pakka rakhne ke liye UptimeRobot se `https://<app>.onrender.com/` ko 5 min me ping karwa do.
- **Upcoming only**: UPCOMING_ONLY=1 (default) - trailer/teaser/first look/release date/announcement wali news hi post hoti hai; box office/review skip. Telegram me `/upcoming on|off` se badlo.

## v2.2 - LIVE mode (24x7 instant posting)
- Kisi bhi feed/site par nayi news aate hi bot **turant post** karta hai: har `LIVE_EVERY_MIN` (default 5) minute me saari feeds check hoti hain.
- 24 ghante chalta hai - **quiet hours ignore** hote hain. Sirf `/pause` se rukta hai.
- Live me sirf `LIVE_MAX_AGE_HOURS` (default 3 ghante) tak ki fresh news aati hai, taaki purana backlog ek saath post na ho. Ek check me max `LIVE_MAX_PER_CHECK` (5) posts, baaki agle check me.
- Telegram commands: `/live on|off`, `/liveevery 5`. `/live off` karne par purana hourly/fixed schedule wapas.
- Admin ko report sirf tab aati hai jab kuch post/skip/fail hua (khali checks par spam nahi).
- `LIVE_MODE=0` env se bhi band kar sakte ho.
