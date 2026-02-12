import argparse
import json
import logging

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.options.pipeline_options import SetupOptions


def is_valid(record: dict) -> bool:
    """
    Return True only if the record has no None values.
    """
    for k, v in record.items():
        if v is None:
            return False
    return True


def convert_units(record: dict) -> dict:
    """
    Convert:
      pressure_kpa -> pressure_psi using psi = kPa / 6.895
      temperature_c -> temperature_f using F = C*1.8 + 32
    """
    result = dict(record)

    if "pressure_kpa" in result:
        kpa = float(result["pressure_kpa"])
        result["pressure_psi"] = kpa / 6.895

    if "temperature_c" in result:
        c = float(result["temperature_c"])
        result["temperature_f"] = c * 1.8 + 32.0

    return result


def run(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--input_topic", required=True)
    parser.add_argument("--output_topic", required=True)
    known_args, pipeline_args = parser.parse_known_args(argv)

    pipeline_options = PipelineOptions(pipeline_args)
    pipeline_options.view_as(SetupOptions).save_main_session = True

    with beam.Pipeline(options=pipeline_options) as p:

        records = (
            p
            | "ReadFromPubSub" >> beam.io.ReadFromPubSub(topic=known_args.input_topic)
            | "DecodeBytes" >> beam.Map(lambda b: b.decode("utf-8"))
            | "ParseJSON" >> beam.Map(json.loads)
        )

        cleaned = (
            records
            | "FilterNoneValues" >> beam.Filter(is_valid)
            | "ConvertUnits" >> beam.Map(convert_units)
        )

        (
            cleaned
            | "ToJSONBytes" >> beam.Map(lambda x: json.dumps(x).encode("utf-8"))
            | "WriteToPubSub" >> beam.io.WriteToPubSub(topic=known_args.output_topic)
        )


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()
