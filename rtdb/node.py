"""
Nodo de base de datos en tiempo real
Puede operar como primario (maneja escrituras) o secundario (réplica)
"""

import threading
import time
import json
from typing import Dict, List, Optional, Any
from dataclasses import dataclass

from config import NodeConfig, NodeRole, ReplicationMode, ConsistencyLevel, DEFAULT_CONFIG
from storage import InMemoryStorage, WriteAheadLog, ActuatorCommand, TimestampedData
from scheduler import Scheduler, SchedulerFactory, Task, TaskType
from concurrency import ResourceManager
from coordinator import Coordinator


class DatabaseNode:
    """
    Nodo de base de datos en tiempo real
    Implementa almacenamiento, replicación y manejo de transacciones
    """
    
    def __init__(self, config: NodeConfig, coordinator: Coordinator = None):
        self.config = config
        self.coordinator = coordinator
        self.storage = InMemoryStorage()
        self.wal = WriteAheadLog(f"wal_node_{config.node_id}.log")
        self.resource_manager = ResourceManager()
        self.scheduler: Scheduler = None
        
        # Replicación
        self.replication_mode = ReplicationMode.ASYNC
        self.pending_replications: List[Dict] = []
        self._replication_lock = threading.Lock()
        
        # Estado del nodo
        self._running = False
        self._cleanup_thread = None
        self._replication_thread = None
        
        # Métricas
        self.metrics = {
            "reads": 0,
            "writes": 0,
            "missed_deadlines": 0,
            "failed_replications": 0,
            "start_time": time.time()
        }
        
        # Registrar recursos compartidos
        self.resource_manager.register_resource("sensor_data", ceiling_priority=50)
        self.resource_manager.register_resource("actuator_commands", ceiling_priority=100)
        
        # Inicializar planificador
        self._init_scheduler()
        
        # Recuperar del WAL si existe
        self._recover_from_wal()
    
    def _init_scheduler(self):
        """Inicializa el planificador según política configurada"""
        try:
            self.scheduler = SchedulerFactory.create(DEFAULT_CONFIG.scheduler_policy)
            
            # Crear tarea de limpieza periódica
            cleanup_task = Task(
                id=1,
                name="cleanup_stale_data",
                task_type=TaskType.PERIODIC,
                priority=100,
                execution_time_us=1000,
                period_us=10_000_000,  # Cada 10 segundos
                func=self.storage.cleanup_stale_data
            )
            self.scheduler.add_task(cleanup_task)
            
            # Crear tarea de métricas
            metrics_task = Task(
                id=2,
                name="update_metrics",
                task_type=TaskType.PERIODIC,
                priority=200,
                execution_time_us=500,
                period_us=5_000_000,  # Cada 5 segundos
                func=self._update_metrics
            )
            self.scheduler.add_task(metrics_task)
            
            self.scheduler.start()
        except Exception as e:
            print(f"[Node {self.config.node_id}] Error initializing scheduler: {e}")
            # Crear un scheduler por defecto si falla
            self.scheduler = RateMonotonicScheduler()
            self.scheduler.start()
    
    def _recover_from_wal(self):
        """Recupera estado desde el Write-Ahead Log"""
        try:
            operations = self.wal.recover()
            recovered_count = 0
            for op in operations:
                if op.get("type") == "sensor_reading":
                    self.storage.add_sensor_reading(
                        sensor_id=op["sensor_id"],
                        value=op["value"],
                        validity_us=op.get("validity_us"),
                        timestamp_us=op.get("timestamp_us")
                    )
                    recovered_count += 1
                elif op.get("type") == "actuator_command":
                    cmd = ActuatorCommand(
                        actuator_id=op["actuator_id"],
                        command=op["command"].encode(),
                        deadline_us=op["deadline_us"],
                        priority=op["priority"],
                        timestamp_us=op.get("timestamp_us")
                    )
                    self.storage.add_actuator_command(cmd)
                    recovered_count += 1
            
            if recovered_count > 0:
                print(f"[Node {self.config.node_id}] Recovered {recovered_count} operations from WAL")
        except Exception as e:
            print(f"[Node {self.config.node_id}] Error recovering from WAL: {e}")
    
    def write_sensor_data(self, sensor_id: int, value: float, 
                          validity_us: int = None, 
                          priority: int = 50) -> bool:
        """
        Escribe una lectura de sensor con garantías temporales
        """
        start_time_us = time.time_ns() // 1000
        
        try:
            # Adquirir recurso con Priority Ceiling
            acquired = self.resource_manager.acquire(
                "sensor_data", 
                task_id=self.config.node_id,
                priority=priority
            )
            if not acquired:
                self.metrics["missed_deadlines"] += 1
                return False
            
            # Realizar escritura
            self.storage.add_sensor_reading(sensor_id, value, validity_us)
            
            # Escribir en WAL
            operation = {
                "type": "sensor_reading",
                "sensor_id": sensor_id,
                "value": value,
                "validity_us": validity_us,
                "timestamp_us": time.time_ns() // 1000
            }
            self.wal.write(operation)
            
            # Replicar si es necesario
            if self.replication_mode == ReplicationMode.SYNC:
                self._replicate_sync(operation)
            else:
                self._replicate_async(operation)
            
            self.metrics["writes"] += 1
            return True
            
        except Exception as e:
            print(f"[Node {self.config.node_id}] Write error: {e}")
            return False
        finally:
            self.resource_manager.release("sensor_data", self.config.node_id)
    
    def read_sensor_data(self, sensor_id: int, 
                         consistency: ConsistencyLevel = None) -> Optional[float]:
        """
        Lee datos de un sensor con consistencia temporal
        """
        try:
            value = self.storage.read_sensor(sensor_id)
            self.metrics["reads"] += 1
            return value
            
        except Exception as e:
            print(f"[Node {self.config.node_id}] Read error: {e}")
            return None
    
    def execute_actuator_command(self, actuator_id: int, command: bytes,
                                  deadline_ms: int, priority: int) -> bool:
        """
        Ejecuta un comando en un actuador con plazo estricto
        """
        current_us = time.time_ns() // 1000
        deadline_us = current_us + (deadline_ms * 1000)
        
        # Crear tarea esporádica para el comando
        def execute():
            try:
                # Adquirir recurso de actuador
                self.resource_manager.acquire(
                    "actuator_commands",
                    task_id=self.config.node_id,
                    priority=priority
                )
                
                # Simular ejecución del comando
                time.sleep(0.0001)  # Simular 100us de ejecución
                
                # Registrar comando
                cmd = ActuatorCommand(
                    actuator_id=actuator_id,
                    command=command,
                    deadline_us=deadline_us,
                    priority=priority
                )
                self.storage.add_actuator_command(cmd)
                
                # Escribir en WAL
                operation = {
                    "type": "actuator_command",
                    "actuator_id": actuator_id,
                    "command": command.decode('utf-8', errors='ignore'),
                    "deadline_us": deadline_us,
                    "priority": priority,
                    "timestamp_us": current_us
                }
                self.wal.write(operation)
                
            except Exception as e:
                print(f"[Node {self.config.node_id}] Actuator error: {e}")
            finally:
                self.resource_manager.release("actuator_commands", self.config.node_id)
        
        # Agregar tarea al planificador
        task = Task(
            id=hash(f"{actuator_id}_{current_us}") % 10000,
            name=f"actuator_{actuator_id}",
            task_type=TaskType.SPORADIC,
            priority=priority,
            execution_time_us=500,
            deadline_us=deadline_us,
            func=execute
        )
        
        if self.scheduler:
            self.scheduler.add_task(task)
        
        return True
    
    def _replicate_sync(self, operation: Dict):
        """Replicación sincrónica"""
        pass
    
    def _replicate_async(self, operation: Dict):
        """Replicación asincrónica"""
        with self._replication_lock:
            self.pending_replications.append(operation)
    
    def _replication_worker(self):
        """Worker de replicación asincrónica"""
        while self._running:
            try:
                with self._replication_lock:
                    batch = self.pending_replications[:100]
                    self.pending_replications = self.pending_replications[100:]
                
                if batch:
                    # Simular replicación
                    pass
                
                time.sleep(0.01)  # 10 ms
            except Exception as e:
                print(f"[Node {self.config.node_id}] Replication error: {e}")
    
    def _update_metrics(self):
        """Actualiza métricas internas"""
        try:
            stats = self.storage.get_stats()
            self.metrics["storage_stats"] = stats
        except Exception as e:
            pass
    
    def _cleanup_loop(self):
        """Loop de limpieza periódica"""
        while self._running:
            try:
                self.storage.cleanup_stale_data()
                time.sleep(10)  # Cada 10 segundos
            except Exception as e:
                print(f"[Node {self.config.node_id}] Cleanup error: {e}")
    
    def start(self):
        """Inicia el nodo"""
        self._running = True
        self._cleanup_thread = threading.Thread(target=self._cleanup_loop, daemon=True)
        self._replication_thread = threading.Thread(target=self._replication_worker, daemon=True)
        
        self._cleanup_thread.start()
        self._replication_thread.start()
        
        # Registrar heartbeat con coordinador
        if self.coordinator:
            self.coordinator.register_node(self.config)
        
        print(f"[Node {self.config.node_id}] Started with role {self.config.role.value}")
    
    def stop(self):
        """Detiene el nodo"""
        self._running = False
        if self.scheduler:
            self.scheduler.stop()
        self.wal.close()
        
        if self._cleanup_thread:
            self._cleanup_thread.join(timeout=2.0)
        if self._replication_thread:
            self._replication_thread.join(timeout=2.0)
        
        print(f"[Node {self.config.node_id}] Stopped")
    
    def heartbeat(self):
        """Envía heartbeat al coordinador"""
        if self.coordinator:
            self.coordinator.heartbeat(self.config.node_id)
    
    def get_metrics(self) -> Dict[str, Any]:
        """Obtiene métricas del nodo"""
        uptime = time.time() - self.metrics.get("start_time", time.time())
        
        # Obtener estadísticas del scheduler si está disponible
        scheduler_stats = {}
        if self.scheduler and hasattr(self.scheduler, 'tasks'):
            scheduler_stats = {
                "tasks": len(self.scheduler.tasks) if hasattr(self.scheduler, 'tasks') else 0,
                "invocations": sum(t.invocations for t in self.scheduler.tasks) 
                if hasattr(self.scheduler, 'tasks') else 0
            }
        
        return {
            "node_id": self.config.node_id,
            "role": self.config.role.value,
            "uptime_seconds": uptime,
            "reads": self.metrics.get("reads", 0),
            "writes": self.metrics.get("writes", 0),
            "missed_deadlines": self.metrics.get("missed_deadlines", 0),
            "failed_replications": self.metrics.get("failed_replications", 0),
            "storage": self.storage.get_stats(),
            "scheduler": scheduler_stats,
            "pending_replications": len(self.pending_replications)
        }


# Importar para el scheduler por defecto
from scheduler import RateMonotonicScheduler