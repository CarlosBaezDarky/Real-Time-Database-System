"""
Punto de entrada principal del sistema de base de datos en tiempo real
"""

import time
import threading
import signal
import sys
from typing import List, Optional

from config import NodeConfig, NodeRole, DEFAULT_CONFIG
from coordinator import Coordinator
from node import DatabaseNode


class RTDatabaseSystem:
    """
    Sistema completo de base de datos en tiempo real
    """
    
    def __init__(self, num_nodes: int = 3):
        self.nodes: List[DatabaseNode] = []
        self.coordinator: Optional[Coordinator] = None
        self._running = False
        
        # Configurar nodos
        self._setup_cluster(num_nodes)
    
    def _setup_cluster(self, num_nodes: int):
        """Configura el clúster con nodos primarios y secundarios"""
        
        # Crear coordinador
        coord_config = NodeConfig(
            node_id=0,
            role=NodeRole.COORDINATOR,
            host="localhost",
            port=5000
        )
        self.coordinator = Coordinator(coord_config, heartbeat_interval_ms=100)
        
        # Crear particiones
        # Partición 0: sensores 0-9
        self.coordinator.create_partition(partition_id=0, primary_id=1, secondary_ids=[2])
        # Partición 1: sensores 10-19
        self.coordinator.create_partition(partition_id=1, primary_id=2, secondary_ids=[3])
        # Partición 2: sensores 20-29
        self.coordinator.create_partition(partition_id=2, primary_id=3, secondary_ids=[1])
        
        # Crear nodos
        for i in range(1, num_nodes + 1):
            if i <= 2:
                role = NodeRole.PRIMARY
            else:
                role = NodeRole.SECONDARY
            
            node_config = NodeConfig(
                node_id=i,
                role=role,
                host="localhost",
                port=5000 + i
            )
            
            node = DatabaseNode(node_config, self.coordinator)
            self.nodes.append(node)
        
        # Iniciar coordinador
        self.coordinator.start()
        
        # Iniciar nodos
        for node in self.nodes:
            node.start()
        
        # Pequeña pausa para que todo se estabilice
        time.sleep(0.5)
    
    def start(self):
        """Inicia el sistema"""
        self._running = True
        print("\n=== RTDB System Started ===")
        print(f"Nodes: {len(self.nodes)}")
        print("Press Ctrl+C to stop\n")
    
    def stop(self):
        """Detiene el sistema"""
        print("\nStopping RTDB System...")
        
        for node in self.nodes:
            node.stop()
        
        if self.coordinator:
            self.coordinator.stop()
        
        self._running = False
        print("System stopped")
    
    def run_demo(self):
        """Ejecuta una demostración del sistema"""
        print("\n=== Running Demo ===\n")
        
        # Simular escritura de sensores en diferentes nodos
        print("Writing sensor data...")
        
        # Escritura en nodo primario de partición 0 (sensor 1-10)
        node0 = self.nodes[0]
        for i in range(1, 11):
            node0.write_sensor_data(i, 25.0 + i * 0.5, validity_us=100000)
            print(f"  Sensor {i}: 25.0 + {i*0.5:.1f}")
        
        # Escritura en nodo primario de partición 1 (sensor 11-20)
        node1 = self.nodes[1]
        for i in range(11, 21):
            node1.write_sensor_data(i, 30.0 + (i - 10) * 0.3, validity_us=100000)
            print(f"  Sensor {i}: 30.0 + {(i-10)*0.3:.1f}")
        
        print("\nReading sensor data...")
        
        # Leer datos
        for i in range(1, 21, 2):
            # Determinar qué nodo tiene la partición del sensor
            if i <= 10:
                node = self.nodes[0]
            else:
                node = self.nodes[1]
            
            value = node.read_sensor_data(i)
            if value:
                print(f"  Sensor {i}: {value:.2f}")
            else:
                print(f"  Sensor {i}: No valid data")
        
        print("\nExecuting actuator command with deadline...")
        
        # Ejecutar comando con plazo de 50 ms
        node0.execute_actuator_command(
            actuator_id=1,
            command=b"START_MOTOR",
            deadline_ms=50,
            priority=10
        )
        print("  Command sent: START_MOTOR (deadline: 50ms)")
        
        # Esperar un poco para que se procese el comando
        time.sleep(0.1)
        
        print("\nCluster status:")
        status = self.coordinator.get_cluster_status()
        for node_id, info in status["nodes"].items():
            if node_id == 0:
                print(f"  Node {node_id}: {info['status']} (role: {info['role']})")
            else:
                print(f"  Node {node_id}: {info['status']} (role: {info['role']}, heartbeat: {info['last_heartbeat_ms']:.0f}ms ago)")
        
        print("\nNode metrics:")
        for node in self.nodes:
            metrics = node.get_metrics()
            print(f"  Node {metrics['node_id']}: {metrics['reads']} reads, {metrics['writes']} writes, uptime: {metrics['uptime_seconds']:.1f}s")
        
        print("\n=== Demo Complete ===\n")


def main():
    """Función principal"""
    print("=" * 50)
    print("Real-Time Database (RTDB) System")
    print("=" * 50)
    
    # Crear sistema con 3 nodos
    system = RTDatabaseSystem(num_nodes=3)
    
    # Manejar señal de interrupción
    def signal_handler(sig, frame):
        print("\n")
        system.stop()
        sys.exit(0)
    
    signal.signal(signal.SIGINT, signal_handler)
    
    # Iniciar sistema
    system.start()
    
    # Ejecutar demostración
    system.run_demo()
    
    # Mantener el sistema corriendo
    print("System running. Press Ctrl+C to stop.")
    
    # Loop principal con heartbeats
    try:
        heartbeat_counter = 0
        while True:
            # Enviar heartbeats cada 200ms (más frecuente que el timeout de 1200ms)
            time.sleep(0.2)
            
            # Enviar heartbeats a todos los nodos
            for node in system.nodes:
                node.heartbeat()
            
            heartbeat_counter += 1
            
            # Mostrar estado cada 25 heartbeats (5 segundos)
            if heartbeat_counter % 25 == 0:
                status = system.coordinator.get_cluster_status()
                stats = status["statistics"]
                print(f"[Heartbeat] Active data nodes: {stats['active_nodes']}/{stats['total_nodes']} "
                      f"(failed: {stats['failed_nodes']})")
                
                # Mostrar información adicional si hay nodos fallidos
                if stats['failed_nodes'] > 0:
                    for node_id, info in status["nodes"].items():
                        if node_id != 0 and info["status"] == "failed":
                            print(f"  -> Node {node_id} is FAILED, last heartbeat: {info['last_heartbeat_ms']:.0f}ms ago")
    
    except KeyboardInterrupt:
        system.stop()


if __name__ == "__main__":
    main()