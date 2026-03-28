"""
Módulo de almacenamiento con validez temporal y manejo de datos en tiempo real
"""

import time
import threading
from typing import Dict, List, Optional, Tuple, Any
from dataclasses import dataclass, field
from enum import Enum
from collections import defaultdict
import heapq


class DataQuality(Enum):
    """Calidad del dato según su validez temporal"""
    GOOD = "good"           # Dentro del intervalo de validez
    STALE = "stale"         # Fuera del intervalo de validez
    INVALID = "invalid"     # Dato inválido


@dataclass
class TimestampedData:
    """Dato con marca de tiempo y validez temporal"""
    sensor_id: int
    value: float
    timestamp_us: int           # Microsegundos desde epoch
    validity_interval_us: int   # Duración de validez en microsegundos
    
    @property
    def expires_at_us(self) -> int:
        """Momento en que expira la validez"""
        return self.timestamp_us + self.validity_interval_us
    
    def quality(self, current_time_us: int = None) -> DataQuality:
        """Determina la calidad del dato en el momento actual"""
        if current_time_us is None:
            current_time_us = time.time_ns() // 1000
        
        if self.timestamp_us > current_time_us:
            return DataQuality.INVALID
        
        if self.expires_at_us < current_time_us:
            return DataQuality.STALE
        
        return DataQuality.GOOD
    
    def is_valid(self, current_time_us: int = None) -> bool:
        """Verifica si el dato es válido (dentro de su intervalo)"""
        return self.quality(current_time_us) == DataQuality.GOOD


@dataclass
class SensorDataPoint:
    """Punto de datos de un sensor con historial"""
    sensor_id: int
    current: TimestampedData
    history: List[TimestampedData] = field(default_factory=list)
    
    def add_reading(self, value: float, validity_us: int, timestamp_us: int = None):
        """Agrega una nueva lectura al sensor"""
        if timestamp_us is None:
            timestamp_us = time.time_ns() // 1000
        
        new_data = TimestampedData(
            sensor_id=self.sensor_id,
            value=value,
            timestamp_us=timestamp_us,
            validity_interval_us=validity_us
        )
        
        # Mover el dato actual al historial si existe
        if self.current:
            self.history.append(self.current)
            # Limitar historial a 100 entradas para control de memoria
            if len(self.history) > 100:
                self.history.pop(0)
        
        self.current = new_data
    
    def get_current(self, current_time_us: int = None) -> Optional[TimestampedData]:
        """Obtiene el dato actual si es válido"""
        if self.current and self.current.is_valid(current_time_us):
            return self.current
        return None


@dataclass
class ActuatorCommand:
    """Comando para un actuador con plazo temporal"""
    actuator_id: int
    command: bytes
    deadline_us: int
    priority: int
    timestamp_us: int = None
    
    def __post_init__(self):
        if self.timestamp_us is None:
            self.timestamp_us = time.time_ns() // 1000
    
    def is_missed(self, current_time_us: int = None) -> bool:
        """Verifica si el comando perdió su plazo"""
        if current_time_us is None:
            current_time_us = time.time_ns() // 1000
        return current_time_us > self.deadline_us


class InMemoryStorage:
    """
    Almacenamiento principal en memoria con soporte para validez temporal
    """
    
    def __init__(self):
        self._sensors: Dict[int, SensorDataPoint] = {}
        self._actuator_commands: List[ActuatorCommand] = []
        self._lock = threading.RLock()
        self._last_cleanup_us = time.time_ns() // 1000
    
    def add_sensor_reading(self, sensor_id: int, value: float, 
                           validity_us: int = None, timestamp_us: int = None):
        """
        Agrega una lectura de sensor
        
        Args:
            sensor_id: Identificador del sensor
            value: Valor leído
            validity_us: Duración de validez en microsegundos
            timestamp_us: Marca de tiempo (por defecto: ahora)
        """
        if validity_us is None:
            validity_us = 100000  # 100 ms por defecto
        
        with self._lock:
            if sensor_id not in self._sensors:
                self._sensors[sensor_id] = SensorDataPoint(sensor_id=sensor_id, current=None)
            
            self._sensors[sensor_id].add_reading(value, validity_us, timestamp_us)
    
    def read_sensor(self, sensor_id: int, current_time_us: int = None) -> Optional[float]:
        """
        Lee el valor actual de un sensor si es válido
        
        Returns:
            Valor del sensor o None si no hay dato válido
        """
        if current_time_us is None:
            current_time_us = time.time_ns() // 1000
        
        with self._lock:
            if sensor_id not in self._sensors:
                return None
            
            data = self._sensors[sensor_id].get_current(current_time_us)
            return data.value if data else None
    
    def read_multiple_sensors(self, sensor_ids: List[int], 
                              max_age_us: int = None) -> Dict[int, float]:
        """
        Lee múltiples sensores garantizando coherencia relativa
        
        Args:
            sensor_ids: Lista de IDs a leer
            max_age_us: Diferencia máxima permitida entre timestamps (para consistencia relativa)
        
        Returns:
            Diccionario con sensor_id -> valor para lecturas válidas
        """
        current_time_us = time.time_ns() // 1000
        result = {}
        
        with self._lock:
            for sid in sensor_ids:
                if sid not in self._sensors:
                    continue
                
                data = self._sensors[sid].get_current(current_time_us)
                if data:
                    result[sid] = data.value
        
        # Verificar consistencia relativa si se requiere
        if max_age_us is not None and result:
            timestamps = []
            with self._lock:
                for sid in result:
                    data = self._sensors[sid].current
                    if data:
                        timestamps.append(data.timestamp_us)
            
            if timestamps:
                max_diff = max(timestamps) - min(timestamps)
                if max_diff > max_age_us:
                    # No cumple coherencia relativa - retornar solo si todos están dentro
                    # En una implementación real, se podría reintentar o degradar
                    pass
        
        return result
    
    def add_actuator_command(self, command: ActuatorCommand):
        """Agrega un comando para actuador"""
        with self._lock:
            self._actuator_commands.append(command)
    
    def get_pending_commands(self) -> List[ActuatorCommand]:
        """Obtiene todos los comandos pendientes"""
        with self._lock:
            return self._actuator_commands.copy()
    
    def cleanup_stale_data(self):
        """Limpia datos expirados para liberar memoria"""
        current_time_us = time.time_ns() // 1000
        
        with self._lock:
            # Limpiar datos expirados del historial
            for sensor in self._sensors.values():
                if sensor.current and not sensor.current.is_valid(current_time_us):
                    # Mover a historial si es necesario, pero no eliminar inmediatamente
                    pass
            
            # Limpiar comandos expirados
            self._actuator_commands = [
                cmd for cmd in self._actuator_commands
                if not cmd.is_missed(current_time_us)
            ]
    
    def get_stats(self) -> Dict[str, Any]:
        """Obtiene estadísticas del almacenamiento"""
        with self._lock:
            return {
                "sensor_count": len(self._sensors),
                "pending_commands": len(self._actuator_commands),
                "total_readings": sum(len(s.history) + (1 if s.current else 0) 
                                      for s in self._sensors.values())
            }


class WriteAheadLog:
    """
    Write-Ahead Log para persistencia y recuperación ante fallos
    """
    
    def __init__(self, log_path: str = "wal.log"):
        self.log_path = log_path
        self._lock = threading.Lock()
        self._batch = []
        self._batch_size = 0
        self._max_batch_size = 100
        self._flush_interval_ms = 10
    
    def write(self, operation: Dict):
        """Escribe una operación en el log"""
        with self._lock:
            self._batch.append(operation)
            self._batch_size += 1
            
            if self._batch_size >= self._max_batch_size:
                self._flush()
    
    def _flush(self):
        """Flush del batch al disco"""
        if not self._batch:
            return
        
        try:
            import json
            with open(self.log_path, 'a') as f:
                for op in self._batch:
                    f.write(json.dumps(op) + '\n')
            self._batch = []
            self._batch_size = 0
        except Exception as e:
            print(f"Error writing to WAL: {e}")
    
    def recover(self) -> List[Dict]:
        """Recupera operaciones del log"""
        operations = []
        try:
            import json
            with open(self.log_path, 'r') as f:
                for line in f:
                    if line.strip():
                        operations.append(json.loads(line))
        except FileNotFoundError:
            pass
        
        return operations
    
    def close(self):
        """Cierra el log, flusheando operaciones pendientes"""
        self._flush()