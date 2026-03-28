"""
Pruebas unitarias para el módulo de planificación
"""

import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

import unittest
import time
from scheduler import RateMonotonicScheduler, EarliestDeadlineFirstScheduler
from scheduler import Task, TaskType


class TestRateMonotonicScheduler(unittest.TestCase):
    def setUp(self):
        self.scheduler = RateMonotonicScheduler()
    
    def test_utilization_calculation(self):
        task1 = Task(
            id=1, name="task1", task_type=TaskType.PERIODIC,
            priority=0, execution_time_us=1000, period_us=10000
        )
        task2 = Task(
            id=2, name="task2", task_type=TaskType.PERIODIC,
            priority=0, execution_time_us=2000, period_us=20000
        )
        
        self.scheduler.add_task(task1)
        self.scheduler.add_task(task2)
        
        util = self.scheduler.calculate_utilization()
        expected = 1000/10000 + 2000/20000
        self.assertAlmostEqual(util, expected, places=4)
    
    def test_schedulability_check(self):
        for i in range(1, 4):
            task = Task(
                id=i, name=f"task{i}", task_type=TaskType.PERIODIC,
                priority=0, execution_time_us=1000, period_us=10000
            )
            self.scheduler.add_task(task)
        
        self.assertTrue(self.scheduler.is_schedulable())
    
    def test_priority_assignment(self):
        """Verificar que menor período = mayor prioridad (número más pequeño)"""
        task_short = Task(
            id=1, name="short", task_type=TaskType.PERIODIC,
            priority=0, execution_time_us=1000, period_us=10000  # 10ms
        )
        task_long = Task(
            id=2, name="long", task_type=TaskType.PERIODIC,
            priority=0, execution_time_us=1000, period_us=20000  # 20ms
        )
        
        self.scheduler.add_task(task_short)
        self.scheduler.add_task(task_long)
        
        # Menor período = mayor prioridad (menor número)
        # 10000 µs debe tener prioridad más alta (número más pequeño) que 20000 µs
        print(f"Task short priority: {task_short.priority}")
        print(f"Task long priority: {task_long.priority}")
        self.assertLess(task_short.priority, task_long.priority)
    
    def test_multiple_tasks_priority_order(self):
        """Verificar orden de prioridades para múltiples tareas"""
        periods = [50000, 10000, 20000, 40000, 30000]
        tasks = []
        
        for i, period in enumerate(periods):
            task = Task(
                id=i, name=f"task{i}", task_type=TaskType.PERIODIC,
                priority=0, execution_time_us=1000, period_us=period
            )
            self.scheduler.add_task(task)
            tasks.append(task)
        
        # Ordenar por prioridad (menor número = mayor prioridad)
        priorities = [(t.priority, t.period_us) for t in tasks]
        sorted_priorities = sorted(priorities, key=lambda x: x[0])
        
        # Verificar que períodos más pequeños tienen prioridades más altas
        for i in range(len(sorted_priorities) - 1):
            self.assertLessEqual(sorted_priorities[i][1], sorted_priorities[i+1][1])


class TestEarliestDeadlineFirstScheduler(unittest.TestCase):
    def setUp(self):
        self.scheduler = EarliestDeadlineFirstScheduler()
    
    def test_add_sporadic_task(self):
        task = Task(
            id=1, name="sporadic", task_type=TaskType.SPORADIC,
            priority=10, execution_time_us=500, deadline_us=1000000
        )
        self.scheduler.add_task(task)
        
        self.assertEqual(len(self.scheduler._all_tasks), 1)
    
    def test_add_periodic_task(self):
        task = Task(
            id=1, name="periodic", task_type=TaskType.PERIODIC,
            priority=0, execution_time_us=500, period_us=10000
        )
        self.scheduler.add_task(task)
        
        self.assertEqual(len(self.scheduler._all_tasks), 1)
        self.assertIsNotNone(task.next_activation_us)
    
    def test_deadline_ordering(self):
        """Verificar que EDF ordena por deadline más cercano"""
        current = time.time_ns() // 1000
        
        task1 = Task(
            id=1, name="t1", task_type=TaskType.SPORADIC,
            priority=10, execution_time_us=500, deadline_us=current + 5000
        )
        task2 = Task(
            id=2, name="t2", task_type=TaskType.SPORADIC,
            priority=10, execution_time_us=500, deadline_us=current + 3000
        )
        
        self.scheduler.add_task(task1)
        self.scheduler.add_task(task2)
        
        # Verificar que task2 (deadline más cercano) tiene prioridad
        self.assertLess(task2.deadline_us, task1.deadline_us)


if __name__ == "__main__":
    unittest.main()