"""The RSS feed catalog (MAR-195, owner decision 2026-11-15).

The owner chose the free public feeds that FinceptTerminal reads
(`fincept-qt/src/services/news/NewsService_Feeds.cpp`, read 2026-11-15): 53 feeds.
Owner decision 2026-11-15 (MAR-195): the 5 feeds that failed from the VPS are removed (un-news 404,
fxstreet, hindu-biz: Cloudflare challenge, mining-com, finextra: 403). 48 feeds stay.
Each row is (id, name, url, category, region, tier). Tier 1 is an official body (central bank,
regulator, UN). Tier 2 is major media. Tiers 3 and 4 are smaller outlets and blogs.

Not verified: whether each feed answers from the VPS. A feed that fails is a named gap in the
read (`dataservices/news_rss.py`), never a quiet feed.
"""
from __future__ import annotations

from typing import NamedTuple


class Feed(NamedTuple):
    id: str
    name: str
    url: str
    category: str
    region: str
    tier: int


_CNBC = "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id="

FEEDS: tuple[Feed, ...] = (
    # Tier 1: central banks, regulators, UN
    Feed("fed-press", "Federal Reserve", "https://www.federalreserve.gov/feeds/press_all.xml", "REGULATORY", "US", 1),
    Feed("ecb-press", "ECB Press", "https://www.ecb.europa.eu/rss/press.html", "REGULATORY", "EU", 1),
    Feed("boe-news", "Bank of England", "https://www.bankofengland.co.uk/rss/news", "REGULATORY", "UK", 1),
    Feed("sec-press", "SEC Press Releases", "https://www.sec.gov/news/pressreleases.rss", "REGULATORY", "US", 1),
    # Tier 2: financial media
    Feed("bloomberg-mkts", "Bloomberg Markets", "https://feeds.bloomberg.com/markets/news.rss", "MARKETS", "GLOBAL", 2),
    Feed("wsj-markets", "WSJ Markets", "https://feeds.a.dj.com/rss/RSSMarketsMain.xml", "MARKETS", "US", 2),
    Feed("wsj-world", "WSJ World", "https://feeds.a.dj.com/rss/RSSWorldNews.xml", "GEOPOLITICS", "GLOBAL", 2),
    Feed("marketwatch", "MarketWatch", "https://feeds.marketwatch.com/marketwatch/topstories/", "MARKETS", "US", 2),
    Feed("cnbc-finance", "CNBC Finance", _CNBC + "100003114", "MARKETS", "US", 2),
    Feed("cnbc-world", "CNBC World", _CNBC + "100727362", "MARKETS", "GLOBAL", 2),
    Feed("cnbc-tech", "CNBC Technology", _CNBC + "19854910", "TECH", "US", 2),
    Feed("seekingalpha", "Seeking Alpha", "https://seekingalpha.com/market_currents.xml", "MARKETS", "US", 2),
    Feed("investing-news", "Investing.com", "https://www.investing.com/rss/news.rss", "MARKETS", "GLOBAL", 2),
    Feed("economist", "The Economist", "https://www.economist.com/finance-and-economics/rss.xml", "ECONOMIC",
         "GLOBAL", 2),
    Feed("benzinga", "Benzinga", "https://www.benzinga.com/feed", "MARKETS", "US", 2),
    Feed("oilprice", "OilPrice.com", "https://oilprice.com/rss/main", "ENERGY", "GLOBAL", 2),
    # Tier 2: crypto
    Feed("coindesk", "CoinDesk", "https://www.coindesk.com/arc/outboundfeeds/rss/", "CRYPTO", "GLOBAL", 2),
    Feed("cointelegraph", "CoinTelegraph", "https://cointelegraph.com/rss", "CRYPTO", "GLOBAL", 2),
    Feed("theblock", "The Block", "https://www.theblock.co/rss.xml", "CRYPTO", "GLOBAL", 2),
    Feed("decrypt", "Decrypt", "https://decrypt.co/feed", "CRYPTO", "GLOBAL", 2),
    # Tier 2: world news
    Feed("bbc-world", "BBC World", "http://feeds.bbci.co.uk/news/world/rss.xml", "GEOPOLITICS", "GLOBAL", 2),
    Feed("bbc-business", "BBC Business", "http://feeds.bbci.co.uk/news/business/rss.xml", "MARKETS", "GLOBAL", 2),
    Feed("aljazeera", "Al Jazeera", "https://www.aljazeera.com/xml/rss/all.xml", "GEOPOLITICS", "GLOBAL", 2),
    Feed("nyt-world", "NYT World", "https://rss.nytimes.com/services/xml/rss/nyt/World.xml", "GEOPOLITICS",
         "GLOBAL", 2),
    Feed("guardian-world", "Guardian World", "https://www.theguardian.com/world/rss", "GEOPOLITICS", "GLOBAL", 2),
    Feed("france24", "France 24", "https://www.france24.com/en/rss", "GEOPOLITICS", "EU", 2),
    Feed("dw-world", "Deutsche Welle", "https://rss.dw.com/rdf/rss-en-all", "GEOPOLITICS", "EU", 2),
    Feed("foreignpolicy", "Foreign Policy", "https://foreignpolicy.com/feed/", "GEOPOLITICS", "GLOBAL", 2),
    Feed("middle-east-eye", "Middle East Eye", "https://www.middleeasteye.net/rss", "GEOPOLITICS", "MENA", 2),
    # Tier 2: Asia and India
    Feed("scmp", "South China Morning Post", "https://www.scmp.com/rss/91/feed", "GEOPOLITICS", "ASIA", 2),
    Feed("nikkei-asia", "Nikkei Asia", "https://asia.nikkei.com/rss/feed/nar", "MARKETS", "ASIA", 2),
    Feed("channel-news-asia", "CNA", "https://www.channelnewsasia.com/rssfeeds/8395986", "MARKETS", "ASIA", 2),
    Feed("livemint", "LiveMint", "https://www.livemint.com/rss/markets", "MARKETS", "INDIA", 2),
    Feed("et-markets", "Economic Times", "https://economictimes.indiatimes.com/rssfeedstopstories.cms", "MARKETS",
         "INDIA", 2),
    Feed("moneycontrol", "MoneyControl", "https://www.moneycontrol.com/rss/latestnews.xml", "MARKETS", "INDIA", 2),
    # Tier 2: tech and fintech
    Feed("techcrunch", "TechCrunch", "https://techcrunch.com/feed/", "TECH", "GLOBAL", 2),
    Feed("wired", "Wired", "https://www.wired.com/feed/rss", "TECH", "US", 2),
    # Tier 3
    Feed("zero-hedge", "ZeroHedge", "https://feeds.feedburner.com/zerohedge/feed", "ECONOMIC", "GLOBAL", 3),
    Feed("calculated-risk", "Calculated Risk", "https://feeds.feedburner.com/CalculatedRisk", "ECONOMIC", "US", 3),
    Feed("wolfstreet", "Wolf Street", "https://wolfstreet.com/feed/", "ECONOMIC", "US", 3),
    Feed("bellingcat", "Bellingcat", "https://www.bellingcat.com/feed/", "GEOPOLITICS", "GLOBAL", 3),
    Feed("arstechnica", "Ars Technica", "https://feeds.arstechnica.com/arstechnica/index", "TECH", "GLOBAL", 3),
    Feed("theverge", "The Verge", "https://www.theverge.com/rss/index.xml", "TECH", "GLOBAL", 3),
    Feed("mit-tech", "MIT Tech Review", "https://www.technologyreview.com/feed/", "TECH", "GLOBAL", 3),
    Feed("carbon-brief", "Carbon Brief", "https://www.carbonbrief.org/feed/", "ENERGY", "GLOBAL", 3),
    # Tier 4: blogs and aggregators
    Feed("hackernews", "Hacker News", "https://hnrss.org/frontpage", "TECH", "GLOBAL", 4),
    Feed("abnormal-returns", "Abnormal Returns", "https://abnormalreturns.com/feed/", "MARKETS", "US", 4),
    Feed("marginal-rev", "Marginal Revolution", "https://marginalrevolution.com/feed", "ECONOMIC", "GLOBAL", 4),
)

BY_ID: dict[str, Feed] = {f.id: f for f in FEEDS}
