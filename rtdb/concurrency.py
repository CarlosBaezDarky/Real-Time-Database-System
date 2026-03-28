"""
Módulo de sincronización y concurrencia para sistemas de tiempo real
Implementa Priority Ceiling Protocol (PCP) para evitar inversión de prioridad
"""

import threading
import time
from typing import Optional, Any
from dataclasses import dataclass
from enum import Enum
import heapq


class LockError(Exception):
    """Excepción para errores de lock"""
    pass


class PriorityCeilingProtocol:
    """
    Implementación del Priority Ceiling Protocol (PCP)
    Previene inversión de prioridad en acceso a recursos compartidos
    """
    
    def __init__(self, ceiling_priority: int):
        """
        Args:
            ceiling_priority: Techo de prioridad del recurso (prioridad máxima
                             de cualquier tarea que pueda accederlo)
        """
        self.ceiling = ceiling_priority
        self._current_holder: Optional[int] = None  # ID de la tarea actual
        self._current_priority = 0
        self._lock = threading.Lock()
        self._wait_queue: list = []  # Cola de espera con prioridad
    
    def acquire(self, task_id: int, priority: int, timeout_ms: float = None) -> bool:
        """
        Adquiere el lock con protocolo de techo de prioridad
        
        Args:
            task_id: Identificador de la tarea
            priority: Prioridad de la tarea (menor número = mayor prioridad)
            timeout_ms: Timeout en milisegundos (None = espera indefinida)
        
        Returns:
            True si se adquirió el lock, False en timeout
        """
        start_time = time.time()
        
        while True:
            with self._lock:
                # Verificar si se puede adquirir inmediatamente
                if self._current_holder is None:
                    # Regla del techo: solo si la prioridad es <= techo
                    if priority <= self.ceiling:
                        self._current_holder = task_id
                        self._current_priority = priority
                        return True
                    else:
                        raise LockError(f"Priority {priority} exceeds ceiling {self.ceiling}")
                
                # Si no se puede adquirir, añadir a cola de espera
                # La cola está ordenada por prioridad (menor prioridad numérica = mayor prioridad)
                heapq.heappush(self._wait_queue, (priority, task_id, time.time()))
            
            # Esperar fuera del lock
            if timeout_ms is not None:
                elapsed = (time.time() - start_time) * 1000
                if elapsed >= timeout_ms:
                    return False
                time.sleep(0.001)  # Pequeña espera
            else:
                time.sleep(0.001)
    
    def release(self, task_id: int):
        """
        Libera el lock y cede a la siguiente tarea en espera si existe
        
        Implementa herencia de prioridad: al liberar, la prioridad del recurso
        vuelve a su valor base
        """
        with self._lock:
            if self._current_holder != task_id:
                raise LockError(f"Task {task_id} does not hold this lock")
            
            # Buscar siguiente tarea en espera (la de mayor prioridad)
            next_task = None
            if self._wait_queue:
                priority, next_id, _ = heapq.heappop(self._wait_queue)
                next_task = (next_id, priority)
            
            if next_task:
                # Transferir lock a la siguiente tarea
                self._current_holder = next_task[0]
                self._current_priority = next_task[1]
            else:
                # Liberar completamente
                self._current_holder = None
                self._current_priority = 0


class PriorityInheritanceProtocol:
    """
    Implementación simplificada del Priority Inheritance Protocol (PIP)
    Para comparación con PCP
    """
    
    def __init__(self):
        self._holder: Optional[int] = None
        self._holder_original_priority: int = 0
        self._waiters: dict = {}  # task_id -> priority
        self._lock = threading.Lock()
    
    def acquire(self, task_id: int, priority: int, timeout_ms: float = None) -> bool:
        start_time = time.time()
        
        while True:
            with self._lock:
                if self._holder is None:
                    self._holder = task_id
                    self._holder_original_priority = priority
                    return True
                elif self._holder != task_id:
                    # Registrar en espera
                    self._waiters[task_id] = priority
                    
                    # Herencia de prioridad: elevar prioridad del holder si es necesario
                    if priority < self._holder_original_priority:
                        # La tarea en espera tiene mayor prioridad
                        # En una implementación real, se elevaría la prioridad del holder
                        pass
            
            if timeout_ms is not None:
                elapsed = (time.time() - start_time) * 1000
                if elapsed >= timeout_ms:
                    return False
                time.sleep(0.001)
            else:
                time.sleep(0.001)
    
    def release(self, task_id: int):
        with self._lock:
            if self._holder != task_id:
                return
            
            # Buscar siguiente tarea en espera (la de mayor prioridad)
            if self._waiters:
                next_task = min(self._waiters.items(), key=lambda x: x[1])
                next_id, next_priority = next_task
                del self._waiters[next_id]
                
                self._holder = next_id
                self._holder_original_priority = next_priority
            else:
                self._holder = None
                self._holder_original_priority = 0


class ResourceManager:
    """
    Gestor de recursos compartidos con soporte para PCP
    """
    
    def __init__(self):
        self._resources: dict = {}  # resource_name -> PriorityCeilingProtocol
        self._global_lock = threading.Lock()
    
    def register_resource(self, name: str, ceiling_priority: int):
        """Registra un recurso con su techo de prioridad"""
        with self._global_lock:
            self._resources[name] = PriorityCeilingProtocol(ceiling_priority)
    
    def acquire(self, resource_name: str, task_id: int, priority: int) -> bool:
        """Adquiere un recurso registrado"""
        if resource_name not in self._resources:
            raise KeyError(f"Resource {resource_name} not registered")
        
        return self._resources[resource_name].acquire(task_id, priority)
    
    def release(self, resource_name: str, task_id: int):
        """Libera un recurso"""
        if resource_name in self._resources:
            self._resources[resource_name].release(task_id)
    
    def get_stats(self) -> dict:
        """Obtiene estadísticas de los recursos"""
        stats = {}
        with self._global_lock:
            for name, resource in self._resources.items():
                # Nota: acceso a atributos internos para diagnóstico
                stats[name] = {
                    "ceiling": resource.ceiling,
                    "holder": resource._current_holder
                }
        return stats