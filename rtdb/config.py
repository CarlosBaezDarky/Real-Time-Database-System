"""
Configuración del sistema de base de datos en tiempo real
"""

import os
from dataclasses import dataclass
from enum import Enum


class NodeRole(Enum):
    """Rol del nodo en la arquitectura distribuida"""
    COORDINATOR = "coordinator"
    PRIMARY = "primary"
    SECONDARY = "secondary"


class ReplicationMode(Enum):
    """Modo de replicación"""
    SYNC = "sync"      # Sincrónica: espera confirmación
    ASYNC = "async"    # Asincrónica: no espera confirmación


class ConsistencyLevel(Enum):
    """Nivel de consistencia para lecturas"""
    ABSOLUTE = "absolute"      # Solo datos dentro de validez temporal
    RELATIVE = "relative"      # Coherencia entre múltiples sensores
    EVENTUAL = "eventual"      # Consistencia eventual (sin garantías temporales)


@dataclass
class NodeConfig:
    """Configuración de un nodo"""
    node_id: int
    role: NodeRole
    host: str = "localhost"
    port: int = 5000
    primary_of: int = None  # Para secundarios, ID de la partición primaria


@dataclass
class SystemConfig:
    """Configuración global del sistema"""
    # Parámetros de tiempo
    default_validity_interval_us: int = 100000  # 100 ms
    scheduler_policy: str = "rms"  # "rms" o "edf"
    
    # Replicación
    replication_mode: ReplicationMode = ReplicationMode.ASYNC
    sync_replication_timeout_ms: int = 5
    
    # Consistencia
    default_consistency: ConsistencyLevel = ConsistencyLevel.ABSOLUTE
    
    # Tolerancia a fallos
    heartbeat_interval_ms: int = 100
    failure_detection_timeout_ms: int = 500
    
    # Memoria
    max_transactions_per_node: int = 10000
    max_events_per_queue: int = 1000


# Configuración por defecto
DEFAULT_CONFIG = SystemConfig()


def load_config() -> SystemConfig:
    """Carga configuración desde variables de entorno"""
    config = SystemConfig()
    
    # Permitir override desde variables de entorno
    if os.getenv("RTDB_SCHEDULER"):
        config.scheduler_policy = os.getenv("RTDB_SCHEDULER")
    
    if os.getenv("RTDB_REPLICATION_MODE"):
        mode = os.getenv("RTDB_REPLICATION_MODE")
        config.replication_mode = ReplicationMode(mode)
    
    return config