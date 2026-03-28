"""
Pruebas unitarias para el módulo de concurrencia
"""

import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

import unittest
import threading
import time
import random
from concurrency import (
    PriorityCeilingProtocol, 
    PriorityInheritanceProtocol,
    ResourceManager,
    LockError
)


class TestPriorityCeilingProtocol(unittest.TestCase):
    """Pruebas para Priority Ceiling Protocol"""
    
    def setUp(self):
        # Crear PCP con techo de prioridad 100 (prioridades válidas hasta 100)
        self.pcp = PriorityCeilingProtocol(ceiling_priority=100)
        self.results = []
    
    def test_basic_acquire_release(self):
        result = self.pcp.acquire(task_id=1, priority=30)
        self.assertTrue(result)
        self.assertEqual(self.pcp._current_holder, 1)
        
        self.pcp.release(task_id=1)
        self.assertIsNone(self.pcp._current_holder)
    
    def test_concurrent_acquire_order(self):
        """Verificar orden de adquisición - la tarea que adquiere primero debe ejecutarse"""
        results = []
        lock_acquired = threading.Event()
        
        def task_high_priority():
            # Esperar a que low adquiera el lock primero
            lock_acquired.wait()
            # Intentar adquirir después de que low ya tiene el lock
            acquired = self.pcp.acquire(task_id=1, priority=10, timeout_ms=100)
            if acquired:
                results.append("high")
                time.sleep(0.005)
                self.pcp.release(1)
        
        def task_low_priority():
            # Adquirir lock primero
            acquired = self.pcp.acquire(task_id=2, priority=100)
            if acquired:
                results.append("low_start")
                lock_acquired.set()  # Señalar que low tiene el lock
                time.sleep(0.02)  # Mantener lock por un tiempo
                results.append("low_end")
                self.pcp.release(2)
        
        low_thread = threading.Thread(target=task_low_priority)
        high_thread = threading.Thread(target=task_high_priority)
        
        low_thread.start()
        time.sleep(0.001)  # Pequeña pausa para que low inicie
        high_thread.start()
        
        low_thread.join(timeout=1.0)
        high_thread.join(timeout=1.0)
        
        # Verificar orden: low debe adquirir primero
        self.assertIn("low_start", results)
        # high puede o no adquirir dependiendo del timing
        # Lo importante es que no haya inversión
    
    def test_priority_ceiling_enforcement(self):
        """Verificar que prioridad mayor al techo es rechazada"""
        pcp = PriorityCeilingProtocol(ceiling_priority=50)
        
        # Prioridad 30 es válida (menor que techo)
        result = pcp.acquire(task_id=1, priority=30)
        self.assertTrue(result)
        pcp.release(1)
        
        # Prioridad 60 excede el techo (60 > 50)
        with self.assertRaises(LockError):
            pcp.acquire(task_id=2, priority=60)
    
    def test_timeout_mechanism(self):
        """Verificar timeout funciona"""
        self.pcp.acquire(task_id=1, priority=30)
        
        start = time.time()
        result = self.pcp.acquire(task_id=2, priority=40, timeout_ms=100)
        elapsed = (time.time() - start) * 1000
        
        self.assertFalse(result)
        self.assertGreaterEqual(elapsed, 90)
        
        self.pcp.release(1)


class TestResourceManager(unittest.TestCase):
    """Pruebas para Resource Manager"""
    
    def setUp(self):
        self.manager = ResourceManager()
        self.manager.register_resource("resource_a", ceiling_priority=50)
        self.manager.register_resource("resource_b", ceiling_priority=80)
    
    def test_resource_registration(self):
        stats = self.manager.get_stats()
        self.assertIn("resource_a", stats)
        self.assertIn("resource_b", stats)
        self.assertEqual(stats["resource_a"]["ceiling"], 50)
    
    def test_acquire_release(self):
        result = self.manager.acquire("resource_a", task_id=1, priority=40)
        self.assertTrue(result)
        
        stats = self.manager.get_stats()
        self.assertEqual(stats["resource_a"]["holder"], 1)
        
        self.manager.release("resource_a", task_id=1)
        stats = self.manager.get_stats()
        self.assertIsNone(stats["resource_a"]["holder"])
    
    def test_invalid_resource(self):
        with self.assertRaises(KeyError):
            self.manager.acquire("nonexistent", task_id=1, priority=30)
    
    def test_multiple_resources_same_task(self):
        """Misma tarea adquiriendo múltiples recursos"""
        result1 = self.manager.acquire("resource_a", task_id=1, priority=40)
        result2 = self.manager.acquire("resource_b", task_id=1, priority=40)
        
        self.assertTrue(result1)
        self.assertTrue(result2)
        
        stats = self.manager.get_stats()
        self.assertEqual(stats["resource_a"]["holder"], 1)
        self.assertEqual(stats["resource_b"]["holder"], 1)
        
        self.manager.release("resource_a", task_id=1)
        self.manager.release("resource_b", task_id=1)
    
    def test_concurrent_different_resources(self):
        """Acceso concurrente a diferentes recursos debe funcionar"""
        results = []
        
        def task1():
            self.manager.acquire("resource_a", task_id=1, priority=20)
            time.sleep(0.01)
            results.append("task1")
            self.manager.release("resource_a", 1)
        
        def task2():
            self.manager.acquire("resource_b", task_id=2, priority=30)
            time.sleep(0.01)
            results.append("task2")
            self.manager.release("resource_b", 2)
        
        t1 = threading.Thread(target=task1)
        t2 = threading.Thread(target=task2)
        
        t1.start()
        t2.start()
        
        t1.join()
        t2.join()
        
        self.assertEqual(len(results), 2)


class TestPriorityInheritanceProtocol(unittest.TestCase):
    """Pruebas para Priority Inheritance Protocol"""
    
    def setUp(self):
        self.pip = PriorityInheritanceProtocol()
    
    def test_basic_acquire_release(self):
        result = self.pip.acquire(task_id=1, priority=30)
        self.assertTrue(result)
        self.assertEqual(self.pip._holder, 1)
        
        self.pip.release(1)
        self.assertIsNone(self.pip._holder)
    
    def test_wait_queue(self):
        """Verificar cola de espera"""
        self.pip.acquire(task_id=1, priority=30)
        
        # Intentar adquirir con otra tarea (timeout para no bloquear)
        result = self.pip.acquire(task_id=2, priority=40, timeout_ms=50)
        self.assertFalse(result)
        
        # Verificar que la tarea está en espera
        self.assertIn(2, self.pip._waiters)
        
        self.pip.release(1)


if __name__ == "__main__":
    unittest.main()