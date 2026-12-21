# jiuse-index slow sync
Keyword indexes built slowly in GitHub Actions (hook in haose/scrape.py,
every ~5 min, <=100 pages/run total, >=2.5s/request).
Keywords round-robin one per run: 熟女(shunu) -> 肥熟(feishu) ->
坦克(tanke) -> 熟妇(shufu), each in its own subdir with
state/index/summary JSON committed back each run. Total source load
is unchanged vs single keyword. Formal site untouched; test site first.
Full-site index evaluation: see FULLSITE.md.
