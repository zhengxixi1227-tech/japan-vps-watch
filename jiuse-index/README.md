# jiuse-index slow sync
Keyword index built slowly in GitHub Actions (hook in haose/scrape.py,
every ~5 min, <=100 pages/run, >=2.5s/request). State/index/summary
JSON live here and are committed back each run.
Next round: bump run-id.txt (and JIUSE_KEYWORD in sync.py default if
changing keyword), push once; hook resumes automatically.
