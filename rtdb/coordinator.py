"""
Nodo coordinador: balanceo de carga y routing de transacciones
"""

import threading
import time
import random
from typing import Dict, List, Optional, Any
from dataclasses import dataclass, field
from enum import Enum

from config import NodeConfig, NodeRole


class NodeStatus(Enum):
    """Estado de un nodo en el clúster"""
    ACTIVE = "active"
    DEGRADED = "degraded"
    FAILED = "failed"
    RECOVERING = "recovering"


@dataclass
class ClusterNode:
    """Representación de un nodo en el clúster"""
    config: NodeConfig
    status: NodeStatus = NodeStatus.ACTIVE
    last_heartbeat_us: int = 0
    partition_id: int = None
    replica_of: int = None


class Coordinator:
    """Nodo coordinador del sistema distribuido"""
    
    def __init__(self, config: NodeConfig, heartbeat_interval_ms: int = 100):
        self.config = config
        self.heartbeat_interval_ms = heartbeat_interval_ms
        self.nodes: Dict[int, ClusterNode] = {}
        self._partitions: Dict[int, List[int]] = {}
        self._lock = threading.Lock()
        self._running = False
        self._heartbeat_thread = None
        
        # Registrar a sí mismo
        self.nodes[config.node_id] = ClusterNode(
            config=config, 
            status=NodeStatus.ACTIVE,
            last_heartbeat_us=time.time_ns() // 1000
        )
    
    def register_node(self, node_config: NodeConfig) -> bool:
        """Registra un nodo en el clúster"""
        with self._lock:
            if node_config.node_id in self.nodes:
                return False
            
            self.nodes[node_config.node_id] = ClusterNode(
                config=node_config,
                status=NodeStatus.ACTIVE,
                last_heartbeat_us=time.time_ns() // 1000
            )
            print(f"[Coordinator] Node {node_config.node_id} registered with role {node_config.role.value}")
            return True
    
    def heartbeat(self, node_id: int) -> bool:
        """Recibe heartbeat de un nodo"""
        with self._lock:
            if node_id not in self.nodes:
                return False
            
            current_us = time.time_ns() // 1000
            self.nodes[node_id].last_heartbeat_us = current_us
            
            # Si estaba en FAILED o RECOVERING, volver a ACTIVE
            if self.nodes[node_id].status in [NodeStatus.FAILED, NodeStatus.RECOVERING]:
                self.nodes[node_id].status = NodeStatus.ACTIVE
                print(f"[Coordinator] Node {node_id} recovered to ACTIVE")
            
            return True
    
    def create_partition(self, partition_id: int, primary_id: int, 
                         secondary_ids: List[int] = None):
        """Crea una partición con réplicas"""
        with self._lock:
            if partition_id in self._partitions:
                return False
            
            self._partitions[partition_id] = [primary_id] + (secondary_ids or [])
            
            if primary_id in self.nodes:
                self.nodes[primary_id].partition_id = partition_id
            
            for sec_id in (secondary_ids or []):
                if sec_id in self.nodes:
                    self.nodes[sec_id].replica_of = partition_id
            
            return True
    
    def route_transaction(self, partition_id: int, transaction: Any) -> Optional[int]:
        """Enruta una transacción al nodo primario de la partición"""
        with self._lock:
            if partition_id not in self._partitions:
                return None
            
            primary_id = self._partitions[partition_id][0]
            node = self.nodes.get(primary_id)
            
            if node and node.status == NodeStatus.ACTIVE:
                return primary_id
            
            for sec_id in self._partitions[partition_id][1:]:
                sec_node = self.nodes.get(sec_id)
                if sec_node and sec_node.status == NodeStatus.ACTIVE:
                    self._promote_secondary(partition_id, sec_id)
                    return sec_id
            
            return None
    
    def _promote_secondary(self, partition_id: int, new_primary_id: int):
        """Promueve un nodo secundario a primario"""
        if partition_id in self._partitions:
            old_primary = self._partitions[partition_id][0]
            self._partitions[partition_id][0] = new_primary_id
            
            if old_primary in self.nodes:
                self.nodes[old_primary].partition_id = None
            if new_primary_id in self.nodes:
                self.nodes[new_primary_id].partition_id = partition_id
                self.nodes[new_primary_id].replica_of = None
            print(f"[Coordinator] Promoted node {new_primary_id} to primary for partition {partition_id}")
    
    def detect_failures(self):
        """Detecta nodos caídos por falta de heartbeat"""
        current_us = time.time_ns() // 1000
        # Aumentar timeout a 1200ms para dar margen con heartbeats de 200ms
        timeout_us = 1200 * 1000  # 1200 ms (1.2 segundos)
        
        with self._lock:
            for node_id, node in self.nodes.items():
                # Saltar el coordinador (nodo 0)
                if node_id == self.config.node_id:
                    continue
                
                time_since_heartbeat = current_us - node.last_heartbeat_us
                
                # Solo marcar como FAILED si pasó el timeout y no estaba ya FAILED
                if time_since_heartbeat > timeout_us and node.status != NodeStatus.FAILED:
                    node.status = NodeStatus.FAILED
                    print(f"[Coordinator] Node {node_id} marked as FAILED (last heartbeat: {time_since_heartbeat/1000:.0f}ms ago)")
                    
                    # Si era primario de alguna partición, promover secundario
                    if node.partition_id is not None:
                        partition_id = node.partition_id
                        if partition_id in self._partitions:
                            for sec_id in self._partitions[partition_id][1:]:
                                sec_node = self.nodes.get(sec_id)
                                if sec_node and sec_node.status == NodeStatus.ACTIVE:
                                    self._promote_secondary(partition_id, sec_id)
                                    break
    
    def start(self):
        """Inicia el coordinador"""
        self._running = True
        self._heartbeat_thread = threading.Thread(target=self._heartbeat_loop, daemon=True)
        self._heartbeat_thread.start()
        print(f"[Coordinator] Started on node {self.config.node_id}")
    
    def _heartbeat_loop(self):
        """Loop de detección de fallos"""
        while self._running:
            self.detect_failures()
            time.sleep(self.heartbeat_interval_ms / 1000.0)
    
    def stop(self):
        """Detiene el coordinador"""
        self._running = False
        if self._heartbeat_thread:
            self._heartbeat_thread.join(timeout=1.0)
    
    def get_cluster_status(self) -> Dict[str, Any]:
        """Obtiene el estado actual del clúster"""
        with self._lock:
            current_us = time.time_ns() // 1000
            
            nodes_info = {}
            for node_id, node in self.nodes.items():
                nodes_info[node_id] = {
                    "status": node.status.value,
                    "role": node.config.role.value,
                    "partition": node.partition_id,
                    "replica_of": node.replica_of,
                    "last_heartbeat_ms": (current_us - node.last_heartbeat_us) / 1000
                }
            
            # Calcular estadísticas (excluyendo el coordinador)
            total_data_nodes = len([n for n_id, n in self.nodes.items() if n_id != self.config.node_id])
            active_data_nodes = sum(1 for n_id, n in self.nodes.items() 
                                   if n_id != self.config.node_id and n.status == NodeStatus.ACTIVE)
            failed_data_nodes = sum(1 for n_id, n in self.nodes.items() 
                                   if n_id != self.config.node_id and n.status == NodeStatus.FAILED)
            
            return {
                "nodes": nodes_info,
                "partitions": self._partitions,
                "statistics": {
                    "total_nodes": total_data_nodes,
                    "active_nodes": active_data_nodes,
                    "failed_nodes": failed_data_nodes,
                    "coordinator_id": self.config.node_id
                }
            }