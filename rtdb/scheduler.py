"""
Módulo de planificación de transacciones en tiempo real
Implementa Rate Monotonic Scheduling (RMS) y Earliest Deadline First (EDF)
"""

import heapq
import threading
import time
from typing import List, Tuple, Optional, Callable, Any
from dataclasses import dataclass, field
from enum import Enum
from abc import ABC, abstractmethod


class TaskType(Enum):
    """Tipo de tarea en el sistema"""
    PERIODIC = "periodic"
    SPORADIC = "sporadic"
    APERIODIC = "aperiodic"


@dataclass
class Task:
    """Representación de una tarea/transacción en tiempo real"""
    id: int
    name: str
    task_type: TaskType
    priority: int           # Prioridad (menor número = mayor prioridad)
    execution_time_us: int  # Tiempo de ejecución peor caso (WCET)
    
    # Para tareas periódicas
    period_us: int = None
    next_activation_us: int = None
    
    # Para tareas esporádicas
    deadline_us: int = None
    min_interarrival_us: int = None
    
    # Función a ejecutar
    func: Callable = None
    
    # Estadísticas
    invocations: int = 0
    missed_deadlines: int = 0
    total_execution_us: int = 0
    
    def __lt__(self, other):
        """Comparador para colas de prioridad"""
        return self.priority < other.priority


class Scheduler(ABC):
    """Clase base abstracta para planificadores"""
    
    def __init__(self):
        self.tasks: List[Task] = []
        self._running = False
        self._thread = None
        self._lock = threading.Lock()
    
    @abstractmethod
    def add_task(self, task: Task):
        """Agrega una tarea al planificador"""
        pass
    
    @abstractmethod
    def _select_next_task(self) -> Optional[Task]:
        """Selecciona la siguiente tarea a ejecutar"""
        pass
    
    def start(self):
        """Inicia el planificador"""
        self._running = True
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
    
    def stop(self):
        """Detiene el planificador"""
        self._running = False
        if self._thread:
            self._thread.join(timeout=1.0)
    
    def _run(self):
        """Loop principal del planificador"""
        while self._running:
            task = self._select_next_task()
            if task:
                self._execute_task(task)
            else:
                time.sleep(0.001)  # Pequeña espera cuando no hay tareas
    
    def _execute_task(self, task: Task):
        """Ejecuta una tarea y registra métricas"""
        start_us = time.time_ns() // 1000
        
        try:
            if task.func:
                task.func()
        except Exception as e:
            print(f"Error executing task {task.name}: {e}")
        
        end_us = time.time_ns() // 1000
        execution_us = end_us - start_us
        
        task.invocations += 1
        task.total_execution_us += execution_us
        
        # Verificar cumplimiento de deadline
        if task.task_type == TaskType.SPORADIC and task.deadline_us:
            if end_us > task.deadline_us:
                task.missed_deadlines += 1


class RateMonotonicScheduler(Scheduler):
    """
    Planificador Rate Monotonic (RMS)
    Prioridades asignadas inversamente al período (menor período = mayor prioridad)
    """
    
    def __init__(self):
        super().__init__()
        self._ready_queue: List[Tuple[int, Task]] = []  # (priority, task)
        self._periodic_tasks: List[Task] = []
    
    def add_task(self, task: Task):
        with self._lock:
            if task.task_type == TaskType.PERIODIC:
                # Asignar prioridad según RMS: menor período = mayor prioridad (número más pequeño)
                if task.period_us:
                    # Prioridad = período en ms (más pequeño = más prioridad)
                    task.priority = task.period_us // 1000
                self._periodic_tasks.append(task)
                self.tasks.append(task)
                
                # Inicializar próxima activación
                task.next_activation_us = time.time_ns() // 1000
            
            elif task.task_type == TaskType.SPORADIC:
                self.tasks.append(task)
                # Para tareas esporádicas, usar prioridad dada
                heapq.heappush(self._ready_queue, (task.priority, task))
    
    def _select_next_task(self) -> Optional[Task]:
        current_us = time.time_ns() // 1000
        
        with self._lock:
            # Activar tareas periódicas que hayan llegado a su período
            for task in self._periodic_tasks:
                if (task.next_activation_us and 
                    current_us >= task.next_activation_us):
                    
                    # Verificar si ya está en la cola
                    in_queue = any(t[1].id == task.id for t in self._ready_queue)
                    if not in_queue:
                        # Actualizar próxima activación
                        task.next_activation_us = current_us + task.period_us
                        heapq.heappush(self._ready_queue, (task.priority, task))
            
            # Seleccionar tarea de mayor prioridad (menor número)
            if self._ready_queue:
                _, task = heapq.heappop(self._ready_queue)
                return task
        
        return None
    
    def calculate_utilization(self) -> float:
        """Calcula la utilización total del sistema"""
        total_util = 0.0
        for task in self._periodic_tasks:
            if task.period_us and task.execution_time_us:
                total_util += task.execution_time_us / task.period_us
        return total_util
    
    def is_schedulable(self) -> bool:
        """
        Verifica la condición de planificabilidad de Liu & Layland
        U ≤ n(2^(1/n) - 1)
        """
        n = len(self._periodic_tasks)
        if n == 0:
            return True
        
        utilization = self.calculate_utilization()
        bound = n * (2 ** (1/n) - 1)
        
        return utilization <= bound


class EarliestDeadlineFirstScheduler(Scheduler):
    """
    Planificador Earliest Deadline First (EDF)
    Prioridad dinámica según el deadline más cercano
    """
    
    def __init__(self):
        super().__init__()
        # Cola de prioridad ordenada por deadline (menor deadline = mayor prioridad)
        self._deadline_queue: List[Tuple[int, Task]] = []
        self._all_tasks: List[Task] = []
    
    def add_task(self, task: Task):
        with self._lock:
            self._all_tasks.append(task)
            self.tasks.append(task)
            
            # Para tareas esporádicas, insertar inmediatamente con su deadline
            if task.task_type == TaskType.SPORADIC and task.deadline_us:
                heapq.heappush(self._deadline_queue, (task.deadline_us, task))
            elif task.task_type == TaskType.PERIODIC:
                # Las tareas periódicas se activan en el scheduler
                task.next_activation_us = time.time_ns() // 1000
    
    def _select_next_task(self) -> Optional[Task]:
        current_us = time.time_ns() // 1000
        
        with self._lock:
            # Activar tareas periódicas cuyo período haya expirado
            for task in self._all_tasks:
                if (task.task_type == TaskType.PERIODIC and 
                    task.next_activation_us and
                    current_us >= task.next_activation_us):
                    
                    # Calcular deadline: tiempo actual + período
                    deadline = current_us + task.period_us
                    heapq.heappush(self._deadline_queue, (deadline, task))
                    
                    # Actualizar próxima activación
                    task.next_activation_us = current_us + task.period_us
            
            # Seleccionar tarea con deadline más cercano
            while self._deadline_queue:
                deadline, task = heapq.heappop(self._deadline_queue)
                
                # Verificar si el deadline ya expiró
                if deadline < current_us:
                    task.missed_deadlines += 1
                    continue
                
                return task
        
        return None
    
    def calculate_demand(self, interval_us: int) -> float:
        """Calcula la demanda de procesamiento en un intervalo"""
        total_demand = 0
        current_us = time.time_ns() // 1000
        
        for task in self._all_tasks:
            if task.task_type == TaskType.PERIODIC and task.period_us:
                # Número de activaciones en el intervalo
                num_activations = interval_us // task.period_us + 1
                total_demand += num_activations * task.execution_time_us
        
        return total_demand / interval_us


class SchedulerFactory:
    """Fábrica para crear planificadores según política"""
    
    @staticmethod
    def create(policy: str) -> Scheduler:
        if policy == "rms":
            return RateMonotonicScheduler()
        elif policy == "edf":
            return EarliestDeadlineFirstScheduler()
        else:
            raise ValueError(f"Unknown scheduler policy: {policy}")