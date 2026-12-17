from pathlib import Path
import os

import numpy as np
import pandas as pd
from sklearn.neighbors import NearestNeighbors

from nlp import EmbedderBase, create_embedder, is_cuda_oom, normalize_tags
from processingcache import StateCacheBase
from utils import VECTOR_LEN, date_str
from utils.fields import BASE_URL, CLASSIFICATIONS, CONTENT, CREATED, EMBEDDING, SITE_NAME, TITLE, URL
from utils.logs import get_logger, log_runtime
from .cacheops import decache_beans, encache_beans
from .states import COLLECTED, EMBEDDED

log = get_logger("analyzerworker")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", os.cpu_count()))

class ClassificationWorker:
    cache: StateCacheBase
    embedder: EmbedderBase
    classifications: dict

    def __init__(
        self,
        cache: StateCacheBase,
        model_path: str,
        context_len: int,        
        batch_size: int = BATCH_SIZE,
        **classification_kwargs
    ):
        self.cache = cache
        self.embedder = create_embedder(model_path=model_path, context_len=context_len, batch_size=batch_size)
        self.batch_size = batch_size
        self.classifications = {key: self._load_label_index(value) for key, value in classification_kwargs.items()}

    @classmethod
    def _load_label_index(cls, path: Path):
        df = pd.read_parquet(path)
        labels = df["id"].tolist()
        vectors = np.asarray(df[EMBEDDING].tolist(), dtype=np.float32)
        index = NearestNeighbors(
            metric="cosine",
            algorithm="brute",
            n_jobs=-1,
        )
        index.fit(vectors)
        return {"labels": labels, "index": index}

    @classmethod
    def _label_batch_search(cls, index_pack: dict, embeddings: list[list[float]]) -> list[list[str]]:
        if not embeddings:
            return []
        labels = index_pack["labels"]
        _, indices = index_pack["index"].kneighbors(
            np.asarray(embeddings, dtype=np.float32),
            n_neighbors=1,
            return_distance=True,
        )
        return [[labels[i] for i in index_row] for index_row in indices]

    def classify_beans(self, beans: list[dict], updates: list[dict]):
        if not self.classifications or not updates:
            return updates
        embeddings = [update[EMBEDDING] for update in updates]
        labels_by_key = {
            key: self._label_batch_search(index_pack, embeddings)
            for key, index_pack in self.classifications.items()
        }
        for index, update in enumerate(updates):
            pack = {}
            for key, labels in labels_by_key.items():
                # NOTE: normalize tags will remove items marked as `undetermined` if it exists in classification labels
                tags = normalize_tags(labels[index])
                if tags: pack[key] = tags[0]

            update[CLASSIFICATIONS] = pack            
        return updates

    @staticmethod
    def bean_content(bean: dict) -> str:
        content = ""
        if site_name := bean.get(SITE_NAME): content += f"SITE NAME: {site_name}\n"
        if created := bean.get(CREATED): content += f"CREATED: {date_str(created)}\n"
        if title := bean.get(TITLE): content += f"TITLE: {title}\n"
        if content := bean.get(CONTENT): content += f"CONTENT: {content}\n"
        return content

    def embed_beans(self, beans: list[dict]):
        
        try:
            vectors = self.embedder.embed_documents([self.bean_content(bean) for bean in beans])
        except Exception as e:
            if not is_cuda_oom(e):
                raise

            if len(beans) == 1:
                log.warning(
                    event="skipped embedding after cuda oom",
                    source=beans[0].get(BASE_URL),
                    url=beans[0].get(URL),
                )
                return []

            midpoint = (len(beans) + 1) // 2
            return self.embed_beans(beans[:midpoint]) + self.embed_beans(beans[midpoint:])

        # Do not advance beans with missing or invalid embeddings.
        return [
            {
                URL: bean[URL], 
                EMBEDDING: vector
            }
            for bean, vector in zip(beans, vectors)
            if vector and len(vector) == VECTOR_LEN
        ]

    @log_runtime(logger=log)
    def run(self): 
        total = 0
        with self.embedder:
            for chunk in decache_beans(
                self.cache, 
                states=COLLECTED, exclude_states=EMBEDDED, 
                batch_size=self.batch_size, 
                log=log
            ):
                try:
                    updates = self.embed_beans(chunk)
                    if not updates:
                        continue
                    updates = self.classify_beans(chunk, updates)
                    log.info(event=EMBEDDED, source=chunk[0][BASE_URL], num_items=len(updates))
                    total += encache_beans(self.cache, EMBEDDED, updates)
                    
                except Exception:
                    log.error(event="failed embedding and classifying",
                        source=chunk[0][BASE_URL],
                        num_items=len(chunk),
                        exc_info=True,
                    )

        log.info(event="embedder completed", total_embedded=total)
        return total

