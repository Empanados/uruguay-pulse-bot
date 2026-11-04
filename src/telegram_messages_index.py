from bisect import bisect_left
from collections import defaultdict
from math import inf
from typing import Dict, List, Optional, Set

import src.config as cfg
from src.data_classes import TelegaMessage


class TelegaMessageIndex:
    """
    In-memory graph & temporal index of Telegram messages (adapted & optimized from DmitriiK/telegram_rag_search).
    Resolves reply_to_msg_id parent/child trees and time-window adjacent posts ('family candidates').
    """

    def __init__(self):
        self.msdg_ids: Dict[int, TelegaMessage] = {}
        self.merged_id_map: Dict[int, int] = {}  # maps any merged sub-msg_id -> canonical msg_id
        self.reply_to_msg_ids: Dict[int, Set[int]] = defaultdict(set)
        self.msg_date_ids: Dict = defaultdict(set)
        self.topics: Dict[int, Set[int]] = {}
        self._sorted_ids: List[int] = []
        self._ids_dirty: bool = False

    def clear(self):
        self.msdg_ids.clear()
        self.merged_id_map.clear()
        self.reply_to_msg_ids.clear()
        self.msg_date_ids.clear()
        self.topics.clear()
        self._sorted_ids.clear()
        self._ids_dirty = False

    def _resolve_id(self, msg_id: Optional[int]) -> Optional[int]:
        if msg_id is None:
            return None
        return self.merged_id_map.get(msg_id, msg_id)

    def add_item(self, msg: TelegaMessage):
        if msg.msg_id not in self.msdg_ids:
            self.msdg_ids[msg.msg_id] = msg
            self.merged_id_map[msg.msg_id] = msg.msg_id
            for sub_id in msg.merged_msg_ids:
                self.merged_id_map[sub_id] = msg.msg_id

            parent_id = self._resolve_id(msg.reply_to_msg_id)
            if parent_id and parent_id != msg.msg_id:
                msg.reply_to_msg_id = parent_id
                self.reply_to_msg_ids[parent_id].add(msg.msg_id)

            self.msg_date_ids[msg.msg_date].add(msg.msg_id)
            tsmid = self.get_topic_starting_msg_id(msg)
            if tsmid not in self.topics:
                self.topics[tsmid] = {msg.msg_id}
            else:
                self.topics[tsmid].add(msg.msg_id)
            self._ids_dirty = True

    def get_message(self, msg_id: int) -> Optional[TelegaMessage]:
        canonical_id = self._resolve_id(msg_id)
        if canonical_id is None:
            return None
        return self.msdg_ids.get(canonical_id)

    def get_parent_messages(self, msg_id: int, max_steps: float = inf) -> List[TelegaMessage]:
        ret_lst: List[TelegaMessage] = []
        visited: Set[int] = set()
        step = 0
        msg = self.get_message(msg_id)
        while msg and msg.reply_to_msg_id and step < max_steps:
            step += 1
            reply_to_msg_id = self._resolve_id(msg.reply_to_msg_id)
            if reply_to_msg_id is None or reply_to_msg_id in visited:
                break
            visited.add(reply_to_msg_id)
            msg = self.get_message(reply_to_msg_id)
            if msg:
                ret_lst.append(msg)
        return ret_lst

    def get_topic_starting_msg_id(self, msg: TelegaMessage, max_steps: int = 1000) -> int:
        step = 0
        visited: Set[int] = {msg.msg_id}
        topic_starting_msg_id = msg.msg_id
        curr: Optional[TelegaMessage] = msg
        while curr and curr.reply_to_msg_id and step < max_steps:
            step += 1
            parent_id = self._resolve_id(curr.reply_to_msg_id)
            if parent_id is None or parent_id in visited:
                break
            visited.add(parent_id)
            topic_starting_msg_id = parent_id
            curr = self.get_message(parent_id)
        return topic_starting_msg_id

    def get_children_messages(self, msg_id: int, max_depth: float = inf) -> List[TelegaMessage]:
        descendants: List[TelegaMessage] = []
        visited: Set[int] = set()
        canonical_root = self._resolve_id(msg_id)
        if canonical_root is None:
            return descendants

        def dfs(parent_msg_id: int, tree_depth: int = 0):
            for child_id in sorted(self.reply_to_msg_ids.get(parent_msg_id, ())):
                if child_id in visited:
                    continue
                visited.add(child_id)
                msg = self.get_message(child_id)
                if not msg:
                    continue
                descendants.append(msg)
                if tree_depth + 1 <= max_depth:
                    dfs(child_id, tree_depth + 1)

        dfs(canonical_root)
        return descendants

    def get_messages_tree(
        self,
        msg_id: int,
        max_depth_down: float = inf,
        max_steps_up: float = inf,
        take_in_direct_relatives: bool = False,
    ) -> List[TelegaMessage]:
        """Builds topic tree around a Telegram message by traversing ancestors and descendants."""
        msg = self.get_message(msg_id)
        if not msg:
            return []
        ancestors = self.get_parent_messages(msg.msg_id, max_steps=max_steps_up)[::-1]
        descendants = self.get_children_messages(msg.msg_id, max_depth=max_depth_down)
        direct_relatives = ancestors + [msg] + descendants

        seen_ids: Set[int] = set()
        family: List[TelegaMessage] = []
        for item in direct_relatives:
            if item.msg_id not in seen_ids:
                seen_ids.add(item.msg_id)
                family.append(item)

        if take_in_direct_relatives:
            for anc in ancestors:
                for rel in self.get_children_messages(anc.msg_id):
                    if rel.msg_id not in seen_ids:
                        seen_ids.add(rel.msg_id)
                        family.append(rel)

        family.sort(key=lambda x: x.msg_id)
        for x in family:
            x.is_in_family = True
        return family

    def _ensure_sorted_ids(self):
        if self._ids_dirty:
            self._sorted_ids = sorted(self.msdg_ids.keys())
            self._ids_dirty = False

    def get_family_candidates(self, family: List[TelegaMessage]) -> List[TelegaMessage]:
        """Finds adjacent posts within near_messages_time_delta and near_messages_number_of_messages_delta."""
        if not family:
            return []
        self._ensure_sorted_ids()

        nm_td = cfg.near_messages_time_delta
        nm_nm = cfg.near_messages_number_of_messages_delta
        family_ids = {x.msg_id for x in family}
        family_sorted = sorted(family, key=lambda x: x.msg_id)
        family_candidates: List[TelegaMessage] = []
        candidate_ids: Set[int] = set()

        for m in family_sorted:
            dt_min, dt_max = m.msg_date - nm_td, m.msg_date + nm_td
            idx = bisect_left(self._sorted_ids, m.msg_id)
            start_idx = max(0, idx - nm_nm)
            end_idx = min(len(self._sorted_ids), idx + nm_nm + 1)

            for neighbor_idx in range(start_idx, end_idx):
                cand_id = self._sorted_ids[neighbor_idx]
                if cand_id in family_ids or cand_id in candidate_ids:
                    continue
                cand_msg = self.msdg_ids[cand_id]
                if dt_min <= cand_msg.msg_date <= dt_max:
                    cand_msg.is_in_family = False
                    family_candidates.append(cand_msg)
                    candidate_ids.add(cand_id)

        return family_candidates

    def get_potential_topic(
        self,
        topic_starting_message: int,
        max_depth_down: float = inf,
        max_steps_up: float = inf,
        take_in_direct_relatives: bool = False,
    ) -> List[TelegaMessage]:
        """Returns reply tree + nearby temporal context messages sorted chronologically."""
        topic_msgs = self.get_messages_tree(
            topic_starting_message,
            max_depth_down=max_depth_down,
            max_steps_up=max_steps_up,
            take_in_direct_relatives=take_in_direct_relatives,
        )
        fc = self.get_family_candidates(topic_msgs)
        topic_msgs.extend(fc)
        topic_msgs.sort(key=lambda x: (x.msg_date, x.msg_id))
        return topic_msgs
