package io.kafbat.ui.controller;

import static io.kafbat.ui.model.ConnectorActionDTO.RESTART;
import static io.kafbat.ui.model.ConnectorActionDTO.RESTART_ALL_TASKS;
import static io.kafbat.ui.model.ConnectorActionDTO.RESTART_FAILED_TASKS;
import static io.kafbat.ui.model.rbac.permission.ConnectorAction.RESET_OFFSETS;
import static io.kafbat.ui.model.rbac.permission.ConnectorAction.VIEW;

import io.kafbat.ui.api.KafkaConnectApi;
import io.kafbat.ui.model.ConnectDTO;
import io.kafbat.ui.model.ConnectorActionDTO;
import io.kafbat.ui.model.ConnectorColumnsToSortDTO;
import io.kafbat.ui.model.ConnectorDTO;
import io.kafbat.ui.model.ConnectorPluginConfigValidationResponseDTO;
import io.kafbat.ui.model.ConnectorPluginDTO;
import io.kafbat.ui.model.FullConnectorInfoDTO;
import io.kafbat.ui.model.NewConnectorDTO;
import io.kafbat.ui.model.SortOrderDTO;
import io.kafbat.ui.model.TaskDTO;
import io.kafbat.ui.model.rbac.AccessContext;
import io.kafbat.ui.model.rbac.permission.ConnectAction;
import io.kafbat.ui.model.rbac.permission.ConnectorAction;
import io.kafbat.ui.service.KafkaConnectService;
import io.kafbat.ui.service.mcp.McpTool;
import java.util.Comparator;
import java.util.Map;
import java.util.Set;
import javax.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@RestController
@RequiredArgsConstructor
@Slf4j
public class KafkaConnectController extends AbstractController implements KafkaConnectApi, McpTool {
  private static final Set<ConnectorActionDTO> RESTART_ACTIONS = Set.of(RESTART, RESTART_FAILED_TASKS,
      RESTART_ALL_TASKS);
  private static final String CONNECTOR_NAME = "connectorName";

  private final KafkaConnectService kafkaConnectService;

  public Mono<ResponseEntity<Flux<ConnectDTO>>> getConnects(String clusterName,
      ServerWebExchange exchange) {

    Flux<ConnectDTO> availableConnects = kafkaConnectService.getConnects(getCluster(clusterName))
        .filterWhen(dto -> accessControlService.isConnectAccessible(dto.getName(), clusterName));

    return Mono.just(ResponseEntity.ok(availableConnects));
  }

  //TODO: Remove unused method?
  public Mono<ResponseEntity<Flux<String>>> getConnectors(String clusterName, String connectName,
      ServerWebExchange exchange) {

    // TODO: test this
    Flux<String> connectors = kafkaConnectService.getConnectorNames(getCluster(clusterName), connectName)
        .filterWhen(
            connector -> accessControlService.isConnectorAccessible(connector, connectName, clusterName));

    var context = AccessContext.builder()
        .cluster(clusterName)
        .connectActions(connectName, ConnectAction.VIEW)
        .operationName("getConnectors")
        .build();

    return Mono.just(ResponseEntity.ok(connectors))
        .doOnEach(sig -> audit(context, sig));
  }

  public Mono<ResponseEntity<ConnectorDTO>> createConnector(String clusterName, String connectName,
      @Valid Mono<NewConnectorDTO> connector,
      ServerWebExchange exchange) {

    return connector.flatMap(connectorDto -> {
        var context = AccessContext.builder()
            .cluster(clusterName)
            .connectorActions(connectorDto.getName() ,connectName, ConnectorAction.CREATE)
            .operationName("createConnector")
            .build();

        return validateAccess(context).then(
            kafkaConnectService.createConnector(getCluster(clusterName), connectName, connector)
                .map(ResponseEntity::ok))
            .doOnEach(sig -> audit(context, sig));
    });
  }

  public Mono<ResponseEntity<ConnectorDTO>> getConnector(String clusterName, String connectName,
      String connectorName,
      ServerWebExchange exchange) {

    var context = AccessContext.builder()
        .cluster(clusterName)
        .connectorActions(connectorName, connectName, ConnectorAction.VIEW)
        .operationName("getConnector")
        .build();

    return validateAccess(context).then(
        kafkaConnectService.getConnector(getCluster(clusterName), connectName, connectorName)
            .map(ResponseEntity::ok))
        .doOnEach(sig -> audit(context, sig));
  }

  public Mono<ResponseEntity<Void>> deleteConnector(String clusterName, String connectName,
      String connectorName,
      ServerWebExchange exchange) {

    var context = AccessContext.builder()
        .cluster(clusterName)
        .connectorActions(connectorName, connectName, ConnectorAction.DELETE)
        .operationName("deleteConnector")
        .operationParams(Map.of(CONNECTOR_NAME, connectName))
        .build();

    return validateAccess(context).then(
        kafkaConnectService.deleteConnector(getCluster(clusterName), connectName, connectorName)
            .map(ResponseEntity::ok))
        .doOnEach(sig -> audit(context, sig));
  }

  @Override
  public Mono<ResponseEntity<Flux<FullConnectorInfoDTO>>> getAllConnectors(
      String clusterName,
      String search,
      ConnectorColumnsToSortDTO orderBy,
      SortOrderDTO sortOrder,
      ServerWebExchange exchange) {
    var context = AccessContext.builder()
        .cluster(clusterName)
        .operationName("getAllConnectors")
        .build();

    var comparator = sortOrder == null || sortOrder.equals(SortOrderDTO.ASC)
        ? getConnectorsComparator(orderBy)
        : getConnectorsComparator(orderBy).reversed();

    Flux<FullConnectorInfoDTO> job = kafkaConnectService.getAllConnectors(getCluster(clusterName), search)
        .filterWhen(dto -> accessControlService.isConnectorAccessible(dto.getName(), dto.getConnect(), clusterName))
        .sort(comparator);

    return Mono.just(ResponseEntity.ok(job))
        .doOnEach(sig -> audit(context, sig));
  }

  public Mono<ResponseEntity<Map<String, Object>>> getConnectorConfig(String clusterName,
      String connectName,
      String connectorName,
      ServerWebExchange exchange) {

    AccessContext context = AccessContext.builder()
        .cluster(clusterName)
        .connectorActions(connectorName, connectName, ConnectorAction.VIEW)
        .operationName("getConnectorConfig")
        .build();

    return validateAccess(context).then(
        kafkaConnectService
            .getConnectorConfig(getCluster(clusterName), connectName, connectorName)
            .map(ResponseEntity::ok))
        .doOnEach(sig -> audit(context, sig));
  }

  public Mono<ResponseEntity<ConnectorDTO>> setConnectorConfig(String clusterName, String connectName,
      String connectorName,
      Mono<Map<String, Object>> requestBody,
      ServerWebExchange exchange) {

    AccessContext context = AccessContext.builder()
        .cluster(clusterName)
        .connectorActions(connectorName, connectName, ConnectorAction.VIEW, ConnectorAction.EDIT)
        .operationName("setConnectorConfig")
        .operationParams(Map.of(CONNECTOR_NAME, connectorName))
        .build();

    return validateAccess(context).then(
        kafkaConnectService
            .setConnectorConfig(getCluster(clusterName), connectName, connectorName, requestBody)
            .map(ResponseEntity::ok))
        .doOnEach(sig -> audit(context, sig));
  }

  @Override
  public Mono<ResponseEntity<Void>> updateConnectorState(String clusterName, String connectName,
      String connectorName,
      ConnectorActionDTO action,
      ServerWebExchange exchange) {
    ConnectorAction[] connectorActions;
    if (RESTART_ACTIONS.contains(action)) {
      connectorActions = new ConnectorAction[] { ConnectorAction.VIEW, ConnectorAction.RESTART };
    } else {
      connectorActions = new ConnectorAction[] { ConnectorAction.VIEW, ConnectorAction.EDIT };
    }

    var context = AccessContext.builder()
        .cluster(clusterName)
        .connectorActions(connectorName, connectName, connectorActions)
        .operationName("updateConnectorState")
        .operationParams(Map.of(CONNECTOR_NAME, connectorName))
        .build();

    return validateAccess(context).then(
        kafkaConnectService
            .updateConnectorState(getCluster(clusterName), connectName, connectorName, action)
            .map(ResponseEntity::ok))
        .doOnEach(sig -> audit(context, sig));
  }

  public Mono<ResponseEntity<Flux<TaskDTO>>> getConnectorTasks(String clusterName,
      String connectName,
      String connectorName,
      ServerWebExchange exchange) {
    var context = AccessContext.builder()
        .cluster(clusterName)
        .connectorActions(connectorName, connectName, ConnectorAction.VIEW)
        .operationName("getConnectorTasks")
        .operationParams(Map.of(CONNECTOR_NAME, connectorName))
        .build();

    return validateAccess(context).thenReturn(
        ResponseEntity
            .ok(kafkaConnectService
                .getConnectorTasks(getCluster(clusterName), connectName, connectorName)))
        .doOnEach(sig -> audit(context, sig));
  }

  public Mono<ResponseEntity<Void>> restartConnectorTask(String clusterName, String connectName,
      String connectorName, Integer taskId,
      ServerWebExchange exchange) {

    var context = AccessContext.builder()
        .cluster(clusterName)
        .connectorActions(connectorName, connectName, ConnectorAction.VIEW, ConnectorAction.RESTART)
        .operationName("restartConnectorTask")
        .operationParams(Map.of(CONNECTOR_NAME, connectorName))
        .build();

    return validateAccess(context).then(
        kafkaConnectService
            .restartConnectorTask(getCluster(clusterName), connectName, connectorName, taskId)
            .map(ResponseEntity::ok))
        .doOnEach(sig -> audit(context, sig));
  }

  public Mono<ResponseEntity<Flux<ConnectorPluginDTO>>> getConnectorPlugins(
      String clusterName, String connectName, ServerWebExchange exchange) {

    var context = AccessContext.builder()
        .cluster(clusterName)
        .connectActions(connectName, ConnectAction.VIEW)
        .operationName("getConnectorPlugins")
        .build();

    return validateAccess(context).then(
        Mono.just(
            ResponseEntity.ok(
                kafkaConnectService.getConnectorPlugins(getCluster(clusterName), connectName))))
        .doOnEach(sig -> audit(context, sig));
  }

  public Mono<ResponseEntity<ConnectorPluginConfigValidationResponseDTO>> validateConnectorPluginConfig(
      String clusterName, String connectName, String pluginName, @Valid Mono<Map<String, Object>> requestBody,
      ServerWebExchange exchange) {
    return kafkaConnectService
        .validateConnectorPluginConfig(
            getCluster(clusterName), connectName, pluginName, requestBody)
        .map(ResponseEntity::ok);
  }

  private Comparator<FullConnectorInfoDTO> getConnectorsComparator(ConnectorColumnsToSortDTO orderBy) {
    var defaultComparator = Comparator.comparing(FullConnectorInfoDTO::getName);
    if (orderBy == null) {
      return defaultComparator;
    }
    return switch (orderBy) {
      case CONNECT -> Comparator.comparing(FullConnectorInfoDTO::getConnect);
      case TYPE -> Comparator.comparing(FullConnectorInfoDTO::getType);
      case STATUS -> Comparator.comparing(fullConnectorInfoDTO -> fullConnectorInfoDTO.getStatus().getState());
      default -> defaultComparator;
    };
  }

  public Mono<ResponseEntity<Void>> resetConnectorOffsets(String clusterName, String connectName,
      String connectorName,
      ServerWebExchange exchange) {

    var context = AccessContext.builder()
        .cluster(clusterName)
        .connectorActions(connectorName, connectName, VIEW, RESET_OFFSETS)
        .operationName("resetConnectorOffsets")
        .operationParams(Map.of(CONNECTOR_NAME, connectorName))
        .build();

    return validateAccess(context).then(
        kafkaConnectService
            .resetConnectorOffsets(getCluster(clusterName), connectName, connectorName)
            .map(ResponseEntity::ok))
        .doOnEach(sig -> audit(context, sig));
  }
}
