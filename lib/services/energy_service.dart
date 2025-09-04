// lib/services/energy_service.dart - З АВТООЧИЩЕННЯМ КЕШУ О 00:00
import 'dart:convert';
import 'dart:async';
import 'package:shared_preferences/shared_preferences.dart';
import '../models/energy_data.dart';
import '../services/api_service.dart';

class EnergyService {
  static final EnergyService _instance = EnergyService._internal();
  factory EnergyService() => _instance;
  EnergyService._internal() {
    _startMidnightCacheCleanup(); // Запускаємо очищення кешу
  }

  final ApiService _apiService = ApiService();

  // Кеш для швидкого доступу
  final Map<String, List<EnergyData>> _cache = {};
  final Map<String, DateTime> _lastFetch = {};
  final Map<String, DateTime> _lastCacheCleanup =
      {}; // ДОДАНО: час останнього очищення кешу

  // Флаг для синхронізації
  final Map<String, bool> _isSyncing = {};

  Timer? _midnightTimer; // ДОДАНО: таймер для очищення о 00:00

  // === АВТОМАТИЧНЕ ОЧИЩЕННЯ КЕШУ О 00:00 ===
  void _startMidnightCacheCleanup() {
    // Перевіряємо кожну хвилину чи не настала опівніч
    _midnightTimer = Timer.periodic(const Duration(minutes: 1), (timer) {
      _checkAndClearCacheAtMidnight();
    });

    print('✅ EnergyService: Midnight cache cleanup timer started');
  }

  void _checkAndClearCacheAtMidnight() {
    final now = DateTime.now();

    // Перевіряємо чи зараз між 00:00 та 00:05 (щоб не пропустити)
    if (now.hour == 0 && now.minute < 5) {
      final today = DateTime(now.year, now.month, now.day);

      // Перевіряємо кожен пристрій
      for (String deviceId in _cache.keys.toList()) {
        final lastCleanup = _lastCacheCleanup[deviceId];

        // Якщо ще не очищували сьогодні
        if (lastCleanup == null || lastCleanup.isBefore(today)) {
          print('🕛 EnergyService: Midnight cleanup for $deviceId');
          _clearDeviceCacheAtMidnight(deviceId);
          _lastCacheCleanup[deviceId] = now;
        }
      }
    }
  }

  Future<void> _clearDeviceCacheAtMidnight(String deviceId) async {
    try {
      // Очищуємо кеш
      _cache.remove(deviceId);
      _lastFetch.remove(deviceId);

      // Очищуємо локальне сховище
      final prefs = await SharedPreferences.getInstance();
      await prefs.remove('energy_$deviceId');
      await prefs.remove('energy_last_fetch_$deviceId');

      print('🧹 EnergyService: Cache cleared for $deviceId at midnight');

      // Примусово синхронізуємо з сервером (який уже очистив дані)
      await _fetchFromAPI(deviceId, '24h');
    } catch (e) {
      print('❌ EnergyService: Error clearing midnight cache for $deviceId: $e');
    }
  }

  // === ДОДАТКОВИЙ МЕТОД: Ручне очищення при отриманні команди resetEnergy ===
  Future<void> handleServerReset(String deviceId) async {
    print('🔄 EnergyService: Handling server reset for $deviceId');
    await _clearDeviceCacheAtMidnight(deviceId);
  }

  // === ГОЛОВНИЙ МЕТОД ДЛЯ MQTT ДАНИХ: ЗАВЖДИ ДОДАЄ ===
  Future<void> addEnergyData(String deviceId, EnergyData data) async {
    try {
      // Перевіряємо чи дані з нового дня (після server reset)
      if (_cache.containsKey(deviceId) && _cache[deviceId]!.isNotEmpty) {
        final lastDataTime = _cache[deviceId]!.last.timestamp;
        final dataTime = data.timestamp;

        // Якщо нові дані мають менше energyKwh ніж останні - це ознака reset
        if (data.energyKwh < _cache[deviceId]!.last.energyKwh) {
          print(
              '🔄 EnergyService: Detected energy reset for $deviceId (${data.energyKwh} < ${_cache[deviceId]!.last.energyKwh})');
          await handleServerReset(deviceId);
        }

        // Або якщо великий розрив у часі (більше 6 годин)
        else if (dataTime.difference(lastDataTime).inHours > 6) {
          print(
              '🕕 EnergyService: Large time gap detected for $deviceId, clearing cache');
          await handleServerReset(deviceId);
        }
      }

      // Ініціалізуємо кеш якщо потрібно
      if (!_cache.containsKey(deviceId)) {
        await _loadFromLocalStorage(deviceId);
        if (!_cache.containsKey(deviceId)) {
          _cache[deviceId] = [];
        }
      }

      _cache[deviceId]!.add(data);
      _cache[deviceId]!.sort((a, b) => a.timestamp.compareTo(b.timestamp));

      print(
          '✅ EnergyService: Added MQTT data point #${_cache[deviceId]!.length} - ${data.powerKw} kW at ${data.timestamp.toString().substring(11, 19)}');

      // Зберігаємо локально НЕГАЙНО
      await _saveToLocalStorage(deviceId);

      // Відправляємо в API асинхронно (не блокуємо)
      _sendToAPI(deviceId, data);

      // Очищуємо дуже старі дані (більше 1 дня) для поточного дня
      if (_cache[deviceId]!.length > 10000) {
        _cleanOldData(deviceId);
      }
    } catch (e) {
      print('EnergyService: Error adding MQTT data: $e');
    }
  }

  // === ОТРИМАННЯ ДАНИХ (для UI) з АВТОСИНХРОНІЗАЦІЄЮ кожні 5 секунд ===
  Future<List<EnergyData>> getEnergyData(String deviceId,
      {String period = '24h'}) async {
    try {
      print('EnergyService: Getting data for $deviceId, period: $period');

      // Завантажуємо з кешу спочатку
      if (!_cache.containsKey(deviceId)) {
        await _loadFromLocalStorage(deviceId);
      }

      // Перевіряємо чи потрібно оновити з API кожні 5 секунд
      final shouldFetch = _shouldFetchFromAPI(deviceId);

      if (shouldFetch) {
        print('EnergyService: Auto-sync triggered (5s interval)');
        // Запускаємо в фоні, не чекаємо
        _fetchFromAPI(deviceId, period);
      }

      // Повертаємо відфільтровані дані з кешу НЕГАЙНО
      final allData = _cache[deviceId] ?? [];
      final filteredData = _filterByPeriod(allData, period);

      print(
          'EnergyService: Returning ${filteredData.length} data points for period $period');
      return filteredData;
    } catch (e) {
      print('EnergyService: Error getting data: $e');
      // Повертаємо кешовані дані навіть при помилці
      return _filterByPeriod(_cache[deviceId] ?? [], period);
    }
  }

  // === ОЧИЩЕННЯ ДАНИХ ===
  Future<void> clearData(String deviceId) async {
    try {
      _cache.remove(deviceId);
      _lastFetch.remove(deviceId);
      _lastCacheCleanup.remove(deviceId); // ДОДАНО

      // Очищуємо локальне сховище
      final prefs = await SharedPreferences.getInstance();
      await prefs.remove('energy_$deviceId');
      await prefs.remove('energy_last_fetch_$deviceId');

      // Очищуємо на сервері (тільки якщо є токен)
      try {
        await _apiService.clearEnergyData(null, deviceId);
        print('EnergyService: Cleared data on server');
      } catch (e) {
        print('EnergyService: Could not clear server data: $e');
      }

      print('EnergyService: All data cleared for $deviceId');
    } catch (e) {
      print('EnergyService: Error clearing data: $e');
    }
  }

  // === ГЕНЕРАЦІЯ ТЕСТОВИХ ДАНИХ ===
  Future<void> generateTestData(String deviceId) async {
    await clearData(deviceId);

    final now = DateTime.now();
    double totalEnergy = 0.0;

    // Генеруємо дані за останні 24 години кожні 15 секунд (5760 записів)
    const totalPoints = 5760; // 24 * 60 * 4 (кожні 15 секунд)

    for (int i = 0; i < totalPoints; i++) {
      final timestamp =
          now.subtract(Duration(seconds: (totalPoints - i - 1) * 15));
      final hour = timestamp.hour;

      // Реалістична потужність залежно від часу доби
      double power;
      if (hour >= 6 && hour < 18) {
        power = 1.5 + 2.0 * (1 - (hour - 12).abs() / 6) + (i % 20) * 0.05;
      } else {
        power = 0.05 + (i % 10) * 0.01;
      }

      totalEnergy += power * (15.0 / 3600.0);

      final energyData = EnergyData(
        deviceId: deviceId,
        powerKw: double.parse(power.toStringAsFixed(3)),
        energyKwh: double.parse(totalEnergy.toStringAsFixed(3)),
        timestamp: timestamp,
      );

      // Додаємо через основний метод
      await addEnergyData(deviceId, energyData);

      // Невелика затримка кожні 100 записів щоб не блокувати UI
      if (i % 100 == 0) {
        await Future.delayed(const Duration(milliseconds: 1));
      }
    }

    print(
        'EnergyService: Generated ${_cache[deviceId]?.length ?? 0} test points (15s intervals, 24h data)');
  }

  // === ПРИВАТНІ МЕТОДИ ===

  // Синхронізація кожні 5 секунд
  bool _shouldFetchFromAPI(String deviceId) {
    final lastFetch = _lastFetch[deviceId];
    if (lastFetch == null) return true;

    return DateTime.now().difference(lastFetch).inSeconds > 5;
  }

  Future<void> _fetchFromAPI(String deviceId, String period) async {
    if (_isSyncing[deviceId] == true) return;

    try {
      _isSyncing[deviceId] = true;
      print('EnergyService: Background API sync (5s interval) for $deviceId');

      final apiData =
          await _apiService.getEnergyData(null, deviceId, period: period);

      if (apiData.isNotEmpty) {
        // Перевіряємо чи API дані "свіжі" (після server reset)
        final existingData = _cache[deviceId] ?? [];

        // Якщо API повернув дані з меншими energyKwh - це означає server reset
        if (existingData.isNotEmpty && apiData.isNotEmpty) {
          final lastLocal = existingData.last.energyKwh;
          final firstApi = apiData.first.energyKwh;

          if (firstApi < lastLocal * 0.5) {
            // Якщо API дані значно менші
            print(
                '🔄 EnergyService: API data indicates server reset, clearing cache');
            _cache[deviceId] = apiData;
          } else {
            // Об'єднуємо API дані з локальним кешем БЕЗ втрати MQTT даних
            final combinedData = <EnergyData>[];
            combinedData.addAll(existingData);

            for (final api in apiData) {
              final isDuplicate = existingData.any((local) =>
                  local.timestamp.difference(api.timestamp).inSeconds.abs() <
                  10);
              if (!isDuplicate) {
                combinedData.add(api);
              }
            }

            combinedData.sort((a, b) => a.timestamp.compareTo(b.timestamp));
            _cache[deviceId] = combinedData;
          }
        } else {
          // Просто замінюємо якщо немає локальних даних
          _cache[deviceId] = apiData;
        }

        await _saveToLocalStorage(deviceId);
        _lastFetch[deviceId] = DateTime.now();

        print(
            'EnergyService: API sync completed - ${_cache[deviceId]?.length ?? 0} total points');
      } else {
        print('EnergyService: No API data returned');
        _lastFetch[deviceId] = DateTime.now();
      }
    } catch (e) {
      print('EnergyService: API sync error: $e');
    } finally {
      _isSyncing[deviceId] = false;
    }
  }

  Future<void> _sendToAPI(String deviceId, EnergyData data) async {
    try {
      _apiService.addEnergyData(null, deviceId, data).then((_) {
        if (DateTime.now().second % 20 == 0) {
          print('✅ EnergyService: Data sent to API - ${data.powerKw} kW');
        }
      }).catchError((error) {
        if (!error.toString().contains('401') &&
            !error.toString().contains('timeout')) {
          print('⚠️ EnergyService: API send failed: $error');
        }
      });
    } catch (e) {
      // Не кидаємо помилку - локальні дані важливіші
    }
  }

  List<EnergyData> _filterByPeriod(List<EnergyData> data, String period) {
    final now = DateTime.now();

    switch (period) {
      case '1h':
        return data
            .where((d) => now.difference(d.timestamp).inHours <= 1)
            .toList();
      case '6h':
        return data
            .where((d) => now.difference(d.timestamp).inHours <= 6)
            .toList();
      case '24h':
        return data
            .where((d) => now.difference(d.timestamp).inHours <= 24)
            .toList();
      case '7d':
        return data
            .where((d) => now.difference(d.timestamp).inDays <= 7)
            .toList();
      case '30d':
        return data
            .where((d) => now.difference(d.timestamp).inDays <= 30)
            .toList();
      case 'all':
        return data;
      default:
        return data
            .where((d) => now.difference(d.timestamp).inHours <= 24)
            .toList();
    }
  }

  void _cleanOldData(String deviceId) {
    if (!_cache.containsKey(deviceId)) return;

    final now = DateTime.now();
    final startOfDay = DateTime(now.year, now.month, now.day);
    final originalCount = _cache[deviceId]!.length;

    _cache[deviceId]!
        .removeWhere((data) => data.timestamp.isBefore(startOfDay));

    if (_cache[deviceId]!.length < originalCount) {
      print(
          'EnergyService: Cleaned ${originalCount - _cache[deviceId]!.length} old records (previous day data)');
    }
  }

  Future<void> _saveToLocalStorage(String deviceId) async {
    try {
      final prefs = await SharedPreferences.getInstance();
      final data = _cache[deviceId] ?? [];

      if (data.isEmpty) return;

      final jsonList = data.map((e) => e.toJson()).toList();
      await prefs.setString('energy_$deviceId', json.encode(jsonList));

      final lastFetch = _lastFetch[deviceId];
      if (lastFetch != null) {
        await prefs.setString(
            'energy_last_fetch_$deviceId', lastFetch.toIso8601String());
      }

      // Зберігаємо час останнього очищення кешу
      final lastCleanup = _lastCacheCleanup[deviceId];
      if (lastCleanup != null) {
        await prefs.setString(
            'energy_last_cleanup_$deviceId', lastCleanup.toIso8601String());
      }

      if (DateTime.now().second == 0) {
        print('EnergyService: Saved ${data.length} points to local storage');
      }
    } catch (e) {
      print('EnergyService: Error saving locally: $e');
    }
  }

  Future<void> _loadFromLocalStorage(String deviceId) async {
    try {
      final prefs = await SharedPreferences.getInstance();
      final jsonString = prefs.getString('energy_$deviceId');

      if (jsonString != null && jsonString.isNotEmpty) {
        final jsonList = json.decode(jsonString) as List;
        _cache[deviceId] = jsonList.map((e) => EnergyData.fromJson(e)).toList();
        _cache[deviceId]!.sort((a, b) => a.timestamp.compareTo(b.timestamp));

        // Завантажуємо час останнього запиту
        final lastFetchString = prefs.getString('energy_last_fetch_$deviceId');
        if (lastFetchString != null) {
          _lastFetch[deviceId] = DateTime.parse(lastFetchString);
        }

        // Завантажуємо час останнього очищення кешу
        final lastCleanupString =
            prefs.getString('energy_last_cleanup_$deviceId');
        if (lastCleanupString != null) {
          _lastCacheCleanup[deviceId] = DateTime.parse(lastCleanupString);
        }

        print(
            'EnergyService: Loaded ${_cache[deviceId]!.length} points from local storage');
      } else {
        _cache[deviceId] = [];
      }
    } catch (e) {
      print('EnergyService: Error loading from local storage: $e');
      _cache[deviceId] = [];
    }
  }

  // === ПУБЛІЧНІ ГЕТТЕРИ ДЛЯ СТАТИСТИКИ ===
  int getCacheSize(String deviceId) {
    return _cache[deviceId]?.length ?? 0;
  }

  DateTime? getLastFetchTime(String deviceId) {
    return _lastFetch[deviceId];
  }

  bool isSyncing(String deviceId) {
    return _isSyncing[deviceId] ?? false;
  }

  // === СИНХРОНІЗАЦІЯ З СЕРВЕРОМ ===
  Future<void> syncWithServer(String deviceId) async {
    try {
      print('EnergyService: Manual full sync requested for $deviceId');
      await _fetchFromAPI(deviceId, 'all');
    } catch (e) {
      print('EnergyService: Full sync error: $e');
      rethrow;
    }
  }

  // === ОЧИЩЕННЯ РЕСУРСІВ ===
  void dispose() {
    _midnightTimer?.cancel();
    print('EnergyService: Disposed, midnight timer cancelled');
  }
}

// Розширення для фільтрації (залишаємо для сумісності)
extension EnergyDataFilter on List<EnergyData> {
  List<EnergyData> lastHours(int hours) {
    final start = DateTime.now().subtract(Duration(hours: hours));
    return where((data) => data.timestamp.isAfter(start)).toList();
  }

  List<EnergyData> lastDays(int days) {
    final start = DateTime.now().subtract(Duration(days: days));
    return where((data) => data.timestamp.isAfter(start)).toList();
  }
}
