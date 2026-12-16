nextflow.enable.dsl = 2

include { meaCodeDigest } from '../code_identity'

// An outside result in place of preprocessing (import_prepared) or Kilosort4
// (import_sorted): capsules/import_outside writes the same files that stage
// writes, so its unchanged boundary packs and verifies them. Opt-in only.

process import_prepared {
    tag 'import-prepared'
    container { task_settings.container }
    stageOutMode 'copy'

    input:
    val task_settings
    tuple val(local_code_identity), path(local_code, stageAs: 'capsule-source')
    val max_duration_minutes
    path ecephys_session_input, stageAs: 'capsule/data/ecephys_session'
    path job_dispatch_results, stageAs: 'capsule/data/*'
    path outside_input, stageAs: 'capsule/data/outside_input'

    output:
    tuple val(task_settings), val(execution_record), path('unit-results'), path('capsule/data'), emit: unit_results
    path 'capsule/results/*', emit: results

    script:
    def staged_code_identity = meaCodeDigest([local_code])
    execution_record = [container: task.container ?: '', cpus: task.cpus,
        memory: task.memory?.toString(), time: task.time?.toString(), disk: task.disk?.toString(),
        accelerator: task.accelerator ? [request: task.accelerator.request, limit: task.accelerator.limit] : null]
    """
    #!/usr/bin/env bash
    # MEA staged-code SHA-256: ${staged_code_identity}
    set -e
    MEA_PRODUCER_TASK_ROOT=\$(pwd -P)
    ln -s capsule/results unit-results
    mkdir -p capsule/data capsule/results capsule/scratch
    cp -rL capsule-source capsule/code
    cd capsule/code
    bash run prepared --outside ../data/outside_input --producer ${groovy.json.JsonOutput.toJson(task_settings.import_producer ?: 'an outside pipeline')}
    cd "\$MEA_PRODUCER_TASK_ROOT"
    # MEA producer-location recorder SHA-256: ${task_settings.producer_location_identity}
    export MEA_PRODUCER_LOCATION_SHA="${task_settings.producer_location_identity}"
    ${task_settings.producer_location_script}
    echo "[${task.tag}] completed!"
    """
}

process import_sorted {
    tag 'import-sorted'
    container { task_settings.container }
    stageOutMode 'copy'

    input:
    val task_settings
    tuple val(local_code_identity), path(local_code, stageAs: 'capsule-source')
    val max_duration_minutes
    path preprocessing_results, stageAs: 'capsule/data/*'
    path outside_input, stageAs: 'capsule/data/outside_input'

    output:
    tuple val(task_settings), val(execution_record), path('unit-results'), path('capsule/data'), emit: unit_results
    path 'capsule/results/*', emit: results

    script:
    def staged_code_identity = meaCodeDigest([local_code])
    execution_record = [container: task.container ?: '', cpus: task.cpus,
        memory: task.memory?.toString(), time: task.time?.toString(), disk: task.disk?.toString(),
        accelerator: task.accelerator ? [request: task.accelerator.request, limit: task.accelerator.limit] : null]
    """
    #!/usr/bin/env bash
    # MEA staged-code SHA-256: ${staged_code_identity}
    set -e
    MEA_PRODUCER_TASK_ROOT=\$(pwd -P)
    ln -s capsule/results unit-results
    mkdir -p capsule/data capsule/results capsule/scratch
    cp -rL capsule-source capsule/code
    cd capsule/code
    bash run sorted --outside ../data/outside_input --producer ${groovy.json.JsonOutput.toJson(task_settings.import_producer ?: 'an outside pipeline')}
    cd "\$MEA_PRODUCER_TASK_ROOT"
    # MEA producer-location recorder SHA-256: ${task_settings.producer_location_identity}
    export MEA_PRODUCER_LOCATION_SHA="${task_settings.producer_location_identity}"
    ${task_settings.producer_location_script}
    echo "[${task.tag}] completed!"
    """
}
