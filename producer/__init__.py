"""Synthetic sports live-betting event producer.

Simulates football matches, builds live-game and live-odds events that follow
the contracts in ``schemas/``, optionally injects data-quality faults, and
publishes the events to Kafka (Aiven for Apache Kafka or a local broker).

Run with:  python -m producer --help
"""
