# PulseDrop Deployment Guide (Beginner)

## Important first
This app is a long-running video downloader. Vercel is not ideal for this type of backend because Vercel functions are short-lived and stateless.

Best result:
- Put code on GitHub
- Host backend on Render (or Railway)
- Optional: host a future frontend on Vercel

## 1) Upload to GitHub (no coding)
1. Install GitHub Desktop.
2. Open GitHub Desktop -> File -> Add local repository.
3. Pick this folder.
4. If asked to create a repository, click Create.
5. Write commit message: "Initial PulseDrop app".
6. Click Commit to main.
7. Click Publish repository.
8. Choose Public or Private.

## 2) Recommended hosting (Render)
1. Create a Render account.
2. Click New + -> Web Service.
3. Connect your GitHub account.
4. Choose your repository.
5. Use these settings:
   - Runtime: Python 3
   - Build Command: pip install -r requirements.txt
   - Start Command: python hello.py --serve --host 0.0.0.0 --port $PORT
6. Click Create Web Service.
7. Wait for deploy.
8. Open the Render URL and test.

## 3) If you still want Vercel
Vercel can host static/frontend very well, but this backend may fail/time out for downloads.
Use Vercel only for UI and keep downloader API on Render.

## 4) Before showing to audience
- Add your app disclaimer and terms.
- Test with YouTube, direct link, and playlist flows.
- Verify ffmpeg and JS runtime availability in health badges.
