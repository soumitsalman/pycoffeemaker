import random
from utils.logs import get_logger
from utils.fields import *
import os
import asyncio
from itertools import chain
from typing import Any

from processingcache import AsyncStateCacheBase
from pybeansack import Beansack, Bean, Chatter, Publisher, BEANS, CHATTERS, PUBLISHERS
from pybeansack.models import (
    BASE_URL, CATEGORIES, CONTENT, CONTENT_LENGTH, CREATED, EMBEDDING, ENTITIES,
    KIND, REGIONS, RELATED, RESTRICTED_CONTENT, SENTIMENTS, DOMAIN_NAME, SUMMARY,
    SUMMARY_LENGTH, TAGS, TITLE, TITLE_LENGTH, URL,
)
from pycupboard.pgcupboard import Cupboard
from pycupboard.models import Sip, Source, CAFECITO_SOURCE_ID
from utils import generate_uuid
from utils.dates import usable_created
from utils.kinds import BLOG, NEWS, PODCAST, POST, RESEARCH, DOCUMENTATION, ANNOUNCEMENT, VALID_KINDS
from .states import *
from datacollectors.content_kind.procurement import SUBTYPE_TAGS
from nlp import merge_lists, normalize_tags
from icecream import ic

log = get_logger("porterworker")

BATCH_SIZE = int(os.getenv('BATCH_SIZE', 512))

# Ideology is retained only for categories that can contain political or
# policy-focused content. Keep these IDs aligned with nlp.models.CATEGORIES_LIST.
# NOTE: temporarily disabling category based ideology eligibility
# IDEOLOGY_ELIGIBLE_CATEGORIES = frozenset([
#     "artificial_intelligence",
#     "computing_infrastructure_and_hardware",
#     "cybersecurity_and_privacy",
#     "industry_and_manufacturing",
#     "economics_accounting_and_finance",
#     "business_marketing_and_employment",
#     "politics_and_global_affairs",
#     "law_crime_and_public_safety",
#     "civil_rights_migration_and_society",
#     "health_and_wellness",
#     "earth_space_climate_and_environment",
#     "agriculture_and_food_production",
#     "transportation_and_logistics",
#     "construction_housing_and_real_estate",
#     "education_and_humanities",
#     "arts_culture_media_and_entertainment",
#     "fashion_beauty_and_consumer_affairs",
# ])

IDEOLOGY_ELIGIBLE_KINDS = frozenset([NEWS, BLOG, POST, PODCAST, ANNOUNCEMENT, RESEARCH])

class BeansackPorter:
    cache: AsyncStateCacheBase

    def __init__(self, cache: AsyncStateCacheBase):
        self.cache = cache
    
    @classmethod
    def _prep_beans(cls, beans: list[dict]):
        """Merges beans, replaces content with cdn url"""
        for bean in beans:
            if entity_pack := bean.pop(ENTITIES, None):                
                if entities := merge_lists(
                    entity_pack.get(PEOPLE), 
                    entity_pack.get(COMPANIES), 
                    entity_pack.get(PRODUCTS), 
                    entity_pack.get(STOCK_TICKERS)
                ):
                    bean[ENTITIES] = entities
                if regions := entity_pack.get(REGIONS):
                    bean[REGIONS] = regions
            if classification_pack := bean.pop(CLASSIFICATIONS, None):
                bean[CATEGORIES] = [classification_pack['category']]
                bean[SENTIMENTS] = [classification_pack['sentiment']]
                if not bean.get(KIND):
                    predicted_kind = classification_pack.get(KIND)
                    if predicted_kind in VALID_KINDS:
                        bean[KIND] = predicted_kind
                if bean.get(KIND) in IDEOLOGY_ELIGIBLE_KINDS:
                    if ideology := classification_pack.get(IDEOLOGY):
                        bean[IDEOLOGY] = ideology
                else:
                    bean.pop(IDEOLOGY, None)
            if not usable_created(bean.get(CREATED)):
                bean[CREATED] = None
        return [Bean(**bean) for bean in beans]

    async def hydrate_beans(self, db: Beansack, target_state: str):
        if beans := await self.cache.get(
            BEANS,
            states=[COLLECTED, EMBEDDED, EXTRACTED],
            exclude_states=target_state,
        ):  
            log.info(event="porting:beans", to="beansack", num_items=len(beans))  
            count = await asyncio.to_thread(db.store_beans, self._prep_beans(beans))
            log.info(event="ported:beans", to="beansack", num_items=count)                
            await self.cache.set(BEANS, target_state, [{URL: b[URL]} for b in beans])
            return count
        return 0

    @classmethod
    def _prep_publishers(cls, publishers: list[dict]):
        for pub in publishers:
            if not pub.get(DOMAIN_NAME):
                pub[DOMAIN_NAME] = pub.pop("source")
        return [Publisher(**pub) for pub in publishers]

    async def hydrate_publishers(self, db: Beansack, target_state: str):
        if publishers := await self.cache.get(PUBLISHERS, states=COLLECTED, exclude_states=target_state):
            log.info(event="porting:publishers", to="beansack", num_items=len(publishers))
            count = await asyncio.to_thread(db.store_publishers, self._prep_publishers(publishers))
            log.info(event="ported:publishers", to="beansack", num_items=count)
            await self.cache.set(PUBLISHERS, target_state, [{BASE_URL: p[BASE_URL]} for p in publishers])
            return count
        return 0

    @classmethod
    def prep_related(cls, beans: list[dict]):
        items = {}
        for bean in beans:
            url = bean[URL]
            if related := bean.get(RELATED):
                items.update({f"{url}#{r}": {URL: url, "related_url": r} for r in related})
                items.update({f"{r}#{url}": {URL: r, "related_url": url} for r in related})
        return list(items.values())

    async def hydrate_related(self, db: Beansack, target_state: str):
        target = target_state+":link"
        if related_beans := await self.cache.get(BEANS, states=CLUSTERED, exclude_states=target):
            log.info(event="porting:bean_links", to="beansack", num_items=len(related_beans))
            count = await asyncio.to_thread(db.store_related, related_beans)
            log.info(event="ported:bean_links", to="beansack", num_items=count)
            await self.cache.set(BEANS, target, [{URL: b[URL]} for b in related_beans])
            return count
        return 0

    async def hydrate_chatters(self, db: Beansack, target_state: str):
        if chatters := await self.cache.get(CHATTERS, states=COLLECTED, exclude_states=target_state):
            # save the ids for cache resetting
            ids = [{"id": pkg['id']} for pkg in chatters]
            chatters = list(chain(*(pkg['chatters'] for pkg in chatters)))
            log.info(event="porting:chatters", to="beansack", num_items=len(chatters))
            count = await asyncio.to_thread(db.store_chatters, [Chatter(**ch) for ch in chatters])
            log.info(event="ported:chatters", to="beansack", num_items=count)
            await self.cache.set(CHATTERS, target_state, ids)
            return count
        return 0    

    async def run(self, db: Beansack, target_state: str = BEANSACKED):
        """Ports beans, publishers and related beans to 1 or more Beansacks"""
        async def hydrate_trends():
            counts = await asyncio.gather(*(
                self.hydrate_related(db, target_state), 
                self.hydrate_chatters(db, target_state)
            ))
            if sum(counts): await asyncio.to_thread(db.optimize)
            return sum(counts)

        counts = await asyncio.gather(*[
            self.hydrate_beans(db, target_state),
            self.hydrate_publishers(db, target_state),
            hydrate_trends(),
        ])
        total_ported = sum(counts)
        log.info(event=f"total {target_state}", num_items=total_ported)
        return total_ported


CUPBOARD_EVENT_KIND = "event"
CUPBOARD_SIGNAL_KIND = "signal"
CUPBOARD_SIGNAL_URL_PREFIX = "https://api.cafecito.tech/espresso/signals/"
MAX_TAGS = 40
_TAG_INDEX_BUDGET = 2000

def _fit_tags(tags: list) -> list:
    fitted, used = [], 24
    for tag in tags or []:
        tag = str(tag)[:48]
        step = 4 + len(tag.encode())
        if used + step > _TAG_INDEX_BUDGET:
            break
        fitted.append(tag)
        used += step
    return fitted

_KEEP_DIGEST_EVENT_TYPE = {
    POST, BLOG, NEWS, PODCAST, RESEARCH, DOCUMENTATION,
}
class CupboardPorter:
    cache: AsyncStateCacheBase

    def __init__(self, cache: AsyncStateCacheBase):
        self.cache = cache

    @classmethod
    def _prep_events(cls, beans: list[dict[str, Any]]):
        beans = [bean for bean in beans if bean.get(DIGEST)]
        for bean in beans:
            if not usable_created(bean.get(CREATED)):
                bean[CREATED] = bean.get(COLLECTED)
            kind = bean.get(KIND)
            if kind in VALID_KINDS and kind not in _KEEP_DIGEST_EVENT_TYPE:
                bean[DIGEST][EVENT_TYPE] = kind
            bean.pop("source", None) # temporary fix until the pipeline is dehydrated
            # CK-011/CK-016: preserve primary document kind as event_type on Cupboard events.
            bean[KIND] = CUPBOARD_EVENT_KIND
            
            # create tags
            entity_tags = []       
            if entity_pack := bean.get(ENTITIES):
                bean[DIGEST] |= entity_pack
                entity_tags = merge_lists(
                    entity_pack.get(PEOPLE), 
                    entity_pack.get(COMPANIES), 
                    entity_pack.get(PRODUCTS), 
                    entity_pack.get(STOCK_TICKERS),
                    entity_pack.get(REGIONS),
                )
            extra_tags = merge_lists(                
                normalize_tags(bean.get(TAGS) or []),
                entity_tags,
            )
            subtype_tags = [tag for tag in extra_tags if tag in SUBTYPE_TAGS]
            bean[TAGS] = _fit_tags(merge_lists(
                subtype_tags,
                bean[DIGEST].get("macro_context"),
                bean[DIGEST].get("event_type"),
                bean[DIGEST].get("impacted_domains"),
                bean.get(CLASSIFICATIONS, {}).get('category'),
                bean.get(CATEGORIES),
                random.sample(extra_tags, min(MAX_TAGS, len(extra_tags))),
            ))

            # renaming events fields for consistency
            if briefing := bean[DIGEST].pop("briefing", None):
                bean[DIGEST][SUMMARY] = briefing
            if event_items := (bean[DIGEST].pop("events", None)):
                bean[DIGEST]["key_points"] = event_items
        return [Sip(**bean) for bean in beans]

    async def hydrate_events(self, db: Cupboard, target_state: str):
        if beans := await self.cache.get(
            BEANS,
            states=[COLLECTED, EMBEDDED, EXTRACTED, DIGESTED],
            exclude_states=target_state,
        ):  
            log.info(event="porting:events", to="cupboard", num_items=len(beans))             
            count = await db.store_sips(self._prep_events(beans))
            log.info(event="ported:events", to="cupboard", num_items=count)                
            await self.cache.set(BEANS, target_state, [{URL: b[URL]} for b in beans])       
            return count
        return 0

    @classmethod
    def _prep_sources(cls, sources: list[dict]):
        for src in sources:
            if not src.get(DOMAIN_NAME):
                src[DOMAIN_NAME] = src.pop("source")        
        return [Source(**src) for src in sources]

    async def hydrate_sources(self, db: Cupboard, target_state: str):
        count = 0
        if sources := await self.cache.get(PUBLISHERS, states=COLLECTED, exclude_states=target_state):
            sources = self._prep_sources(sources)
            log.info(event="porting:sources", to="cupboard", num_items=len(sources))
            count = await db.store_sources(sources)
            log.info(event="ported:sources", to="cupboard", num_items=count)
            await self.cache.set(PUBLISHERS, target_state, [{BASE_URL: p.base_url} for p in sources])
        return count

    async def hydrate_related(self, db: Cupboard, target_state: str):
        # related bean is pulling from the same well so distinguishing related vs regular
        target = target_state+":link"
        if related_beans := await self.cache.get(BEANS, states=CLUSTERED, exclude_states=target):
            log.info(event="porting:event_links", to="cupboard", num_items=len(related_beans))
            count = await db.link_sips(related_beans, "SAME_AS")
            log.info(event="ported:event_links", to="cupboard", num_items=count)
            await self.cache.set(BEANS, target, [{URL: b[URL]} for b in related_beans])
            return count
        return 0

    @classmethod
    def _prep_signals(cls, composites: list[dict]):
        """Adding fields for easier conversion for storage."""
        for comp in composites:
            # this is just for convenient storage and linking ops
            url = CUPBOARD_SIGNAL_URL_PREFIX+comp[ID]
            comp.update({
                "source": CAFECITO_SOURCE_ID,
                KIND: CUPBOARD_SIGNAL_KIND,
                ID: generate_uuid(url),
                URL: url,                
            })
            
            # create tags
            if tags := merge_lists(
                comp.get(TAGS),                
                comp[DIGEST].get('impacted_domains')               
            ):
                comp[TAGS] = _fit_tags(merge_lists(
                    comp.get(CATEGORIES),
                    random.sample(tags, min(len(tags), MAX_TAGS))
                ))

            # renaming events fields for consistency
            if briefing := comp[DIGEST].pop("briefing", None):
                comp[DIGEST][SUMMARY] = briefing
            if event_items := comp[DIGEST].pop("events", None):
                comp[DIGEST]["key_points"] = event_items
        return [Sip(**comp) for comp in composites], composites              

    async def hydrate_signals(self, db: Cupboard, target_state: str):
        count = 0
        if composites := await self.cache.get(COMPOSITES, states=COLLECTED, exclude_states=target_state):
            log.info(event="porting:signals", to="cupboard", num_items=len(composites))
            # saving this for cache resetting
            ids = [{ID: comp[ID]} for comp in composites]
            sips, links = self._prep_signals(composites)
            counts = await asyncio.gather(*[
                db.store_sips(sips),
                db.link_sips(links, "DERIVED_FROM"),
            ])
            log.info(event="ported:signals", to="cupboard", num_items=counts[0], links=counts[1])
            await self.cache.set(COMPOSITES, target_state, ids)
            count = sum(counts)
        return count

    async def run(self, db: Cupboard, target_state: str = CUPBOARDED):
        async with db:
            counts = await asyncio.gather(
                self.hydrate_events(db, target_state),
                self.hydrate_sources(db, target_state),
                self.hydrate_related(db, target_state),
                self.hydrate_signals(db, target_state),
            )
            await db.optimize()
            total_ported = sum(counts)
            log.info(event=f"total {target_state}", num_items=total_ported)
            return total_ported
        
        
        
