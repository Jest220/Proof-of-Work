#!/usr/bin/env python3
# p2p_pow.py
# Версия с Proof-of-Work (PoW)

import threading
import time
import json
import hashlib
import datetime
from typing import List, Optional
import queue

def calculate_hash(index, timestamp, data, previous_hash, nonce=0):
    """
    Хеш блока с учётом nonce.
    Формула: SHA256(index|timestamp|data|previous_hash|nonce)
    """
    s = f"{index}|{timestamp}|{data}|{previous_hash}|{nonce}"
    return hashlib.sha256(s.encode('utf-8')).hexdigest()

class Block:
    def __init__(self, index: int, timestamp: str, data: str, previous_hash: str,
                 creator: Optional[str]=None, nonce: int=0):
        self.index = index
        self.timestamp = timestamp
        self.data = data
        self.previous_hash = previous_hash
        self.creator = creator
        self.nonce = nonce
        # вычисляем хеш с текущим nonce
        self.hash = calculate_hash(self.index, self.timestamp, self.data, self.previous_hash, self.nonce)

    def calculate_hash(self) -> str:
        return calculate_hash(self.index, self.timestamp, self.data, self.previous_hash, self.nonce)

    def mine_block(self, difficulty: int):
        """
        Блок майнится локально: перебирается nonce пока хеш не будет
        начинаться с difficulty нулей в hex представлении.
        """
        target = '0' * difficulty
        self.nonce = 0
        start = time.time()
        while True:
            self.hash = calculate_hash(self.index, self.timestamp, self.data, self.previous_hash, self.nonce)
            if self.hash.startswith(target):
                elapsed = time.time() - start
                print(f"[MINE] Block index={self.index} by {self.creator} mined: nonce={self.nonce} hash={self.hash[:16]}... time={elapsed:.3f}s")
                break
            self.nonce += 1
            # для избежания жёсткой блокировки CPU можно иногда yield
            if self.nonce % 100000 == 0:
                # даём шанс другим потокам
                time.sleep(0)

    def to_dict(self):
        d = {
            "index": self.index,
            "timestamp": self.timestamp,
            "data": self.data,
            "previous_hash": self.previous_hash,
            "nonce": self.nonce,
            "hash": self.hash
        }
        if self.creator is not None:
            d["creator"] = self.creator
        return d

class Blockchain:
    def __init__(self, difficulty: int = 4):
        self.chain: List[Block] = []
        self.difficulty = difficulty
        self.create_genesis_block()

    def create_genesis_block(self):
        ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        genesis = Block(0, ts, "Genesis Block", "0", creator="Network", nonce=0)
        # Для генезиса можно подобрать nonce вручную, но упростим: оставим nonce=0 и хеш не обязателен для сложности
        genesis.hash = genesis.calculate_hash()
        self.chain.append(genesis)

    def add_block(self, data: str, creator: Optional[str]=None) -> Block:
        """
        Создаёт блок с nonce=0, майнит его (mine_block) и добавляет в цепочку.
        """
        idx = len(self.chain)
        ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        prev_hash = self.chain[-1].hash
        block = Block(idx, ts, data, prev_hash, creator=creator, nonce=0)
        # майним локально в момент создания блока
        block.mine_block(self.difficulty)
        # после успешного майнинга добавляем
        self.chain.append(block)
        return block

    def is_valid(self) -> bool:
        if not self.chain:
            return False
        genesis = self.chain[0]
        if genesis.index != 0 or genesis.previous_hash != "0":
            return False
        for i in range(1, len(self.chain)):
            curr = self.chain[i]
            prev = self.chain[i-1]
            if curr.index != prev.index + 1:
                return False
            if curr.previous_hash != prev.hash:
                return False
            recalculated_hash = calculate_hash(curr.index, curr.timestamp, curr.data, curr.previous_hash, curr.nonce)
            if curr.hash != recalculated_hash:
                return False
            # Проверяем PoW для каждого блока (кроме генезиса)
            if not curr.hash.startswith('0' * self.difficulty):
                return False
        return True

    def has_block_at_index(self, index: int) -> bool:
        return index < len(self.chain)

    def add_block_without_validation(self, block: Block):
        """
        Добавляет блок без дополнительного майнинга (используется после проверки в Node.receive_block).
        """
        self.chain.append(block)

    def is_block_valid_for_append(self, block: Block) -> bool:
        """
        Проверяет корректность индекса, previous_hash и что хеш правильно рассчитан и удовлетворяет difficulty.
        """
        expected_index = len(self.chain)
        if block.index != expected_index:
            return False
        if block.previous_hash != self.chain[-1].hash:
            return False
        recalculated_hash = calculate_hash(block.index, block.timestamp, block.data, block.previous_hash, block.nonce)
        if block.hash != recalculated_hash:
            return False
        # проверка PoW:
        if not block.hash.startswith('0' * self.difficulty):
            return False
        return True

class Node:
    def __init__(self, node_id: str, difficulty: int = 4):
        self.node_id = node_id
        # каждый узел хранит собственную копию blockchain с той же сложностью
        self.blockchain = Blockchain(difficulty=difficulty)
        self.peers: List['Node'] = []
        self.incoming_queue = queue.Queue()
        self.lock = threading.Lock()
        self._stop = False
        self.processor_thread = threading.Thread(target=self._process_loop, daemon=True)
        self.processor_thread.start()

    def add_peer(self, peer_node: 'Node'):
        if peer_node not in self.peers and peer_node != self:
            self.peers.append(peer_node)

    def broadcast_block(self, block: Block, delivery_delay: float = 0.0):
        """
        Отправляем копии блока всем peer-ам с симулированной задержкой.
        Мы копируем все поля, включая nonce и hash.
        """
        for peer in self.peers:
            def deliver(p=peer, b=block, d=delivery_delay):
                time.sleep(d)
                copied = Block(b.index, b.timestamp, b.data, b.previous_hash, creator=b.creator, nonce=b.nonce)
                copied.hash = b.hash
                p.incoming_queue.put((copied, self.node_id))
            threading.Thread(target=deliver, daemon=True).start()

    def receive_block(self, block: Block, sender_id: str) -> bool:
        """
        Приём блока: проверяем индекс, previous_hash, корректность хеша и PoW.
        Если всё ок — добавляем и ретранслируем.
        """
        with self.lock:
            expected_index = len(self.blockchain.chain)
            if block.index != expected_index:
                print(f"{self.node_id} Отклонён: неверный индекс (ожидалось {expected_index}, пришёл {block.index}) — от {sender_id}")
                return False
            if not self.blockchain.is_block_valid_for_append(block):
                print(f"{self.node_id} Отклонён: недействительный хэш/previous_hash/PoW — от {sender_id}")
                return False
            if self.blockchain.has_block_at_index(block.index):
                # это редко с текущей логикой, но оставим проверку
                print(f"{self.node_id} Отклонён: блок на индексе {block.index} уже существует — от {sender_id}")
                return False
            # добавляем блок, ретранслируем дальше
            self.blockchain.add_block_without_validation(block)
            self.broadcast_block(block, delivery_delay=0.0)
            creator = block.creator if block.creator is not None else sender_id
            print(f"{self.node_id} принял блок index={block.index} data='{block.data}' creator={creator} (от {sender_id})")
            return True

    def _process_loop(self):
        while not self._stop:
            try:
                block, sender_id = self.incoming_queue.get(timeout=0.1)
                self.receive_block(block, sender_id)
            except queue.Empty:
                continue

    def stop(self):
        self._stop = True
        self.processor_thread.join(timeout=1)

    def create_and_broadcast(self, data: str, delivery_delay_to_peers: float = 0.0) -> Block:
        """
        Создаём локально: майним блок в локальной копии blockchain
        и после успешного майнинга рассылаем его в сеть.
        """
        with self.lock:
            # используем Blockchain.add_block, который сам майнит и добавляет в локальную цепочку
            block = self.blockchain.add_block(data, creator=self.node_id)
        # рассылаем уже замайненный блок
        self.broadcast_block(block, delivery_delay=delivery_delay_to_peers)
        return block

# ----------------- Симуляция работы сети с PoW -----------------

def simulate_pow_conflict(difficulty: int = 3):
    """
    Создаёт 3 узла, настраивает связи и запускает ситуацию, когда два узла
    почти одновременно пытаются добавить блок index=1. Задержки рассылки
    настроены так, чтобы показать конкуренцию.
    """
    node1 = Node("Node_1", difficulty=difficulty)
    node2 = Node("Node_2", difficulty=difficulty)
    node3 = Node("Node_3", difficulty=difficulty)

    nodes = [node1, node2, node3]
    for a in nodes:
        for b in nodes:
            if a != b:
                a.add_peer(b)

    time.sleep(0.2)

    print("=== Симуляция PoW: Node_1 и Node_2 создают блоки почти одновременно ===")
    # Node_1 начнёт рассылать с маленькой задержкой, Node_2 с большей — это даёт шанс Node_1
    b1 = threading.Thread(target=lambda: node1.create_and_broadcast("Документ A передан от node1 к node2", delivery_delay_to_peers=0.01), daemon=True)
    b2 = threading.Thread(target=lambda: node2.create_and_broadcast("Документ B подписан", delivery_delay_to_peers=0.3), daemon=True)

    b1.start()
    # небольшой сдвиг
    time.sleep(0.01)
    b2.start()

    # даём время на майнинг и распространение
    time.sleep(5.0)

    print("\n=== Финальное состояние цепочек ===")
    for n in nodes:
        last = n.blockchain.chain[-1]
        print(f"{n.node_id}: last index={last.index} data='{last.data}' hash={last.hash[:12]}... chain_length={len(n.blockchain.chain)}")

    print("\n=== Проверка целостности цепочек ===")
    for n in nodes:
        print(f"{n.node_id}: is_valid={n.blockchain.is_valid()}")

    for n in nodes:
        n.stop()

def simulate_tamper_and_check(difficulty: int = 3):
    """
    Создаёт сеть, добавляет блокы, затем намеренно портит один блок
    и проверяет, что is_valid() станет False, как того требует задание.
    """
    node = Node("Solo", difficulty=difficulty)
    # добавим пару блоков
    node.create_and_broadcast("Tx1")
    time.sleep(0.5)
    node.create_and_broadcast("Tx2")
    time.sleep(0.5)

    print("\n--- До порчи: is_valid =", node.blockchain.is_valid())
    # Портим блок index=1
    if len(node.blockchain.chain) > 1:
        node.blockchain.chain[1].data = "Изменено злоумышленником"
        # не перемайним — оставляем старый nonce
        node.blockchain.chain[1].hash = node.blockchain.chain[1].calculate_hash()

    print("--- После порчи (без перемайнинга): is_valid =", node.blockchain.is_valid())

    # Попытка перемайнить изменённый блок (для оценки затрат)
    print("\nПопытка перемайнить изменённый блок (попытка восстановить PoW)...")
    if len(node.blockchain.chain) > 1:
        tampered = node.blockchain.chain[1]
        tampered.mine_block(node.blockchain.difficulty)
        # после этого нужно перемайнить все последующие блоки, что дорого
        print("Блок 1 перемайнен. Но последующие блоки остаются неконсистентными (previous_hash не совпадает).")
    print("--- После перемайнинга одного блока: is_valid =", node.blockchain.is_valid())

    node.stop()

if __name__ == '__main__':
    # по умолчанию запускаем демонстрацию конфликта с difficulty=3 (подбери 3 или 4 в зависимости от мощности)
    simulate_pow_conflict(difficulty=3)
    # Затем демонстрация порчи цепочки
    simulate_tamper_and_check(difficulty=3)