/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.kroxylicious.filter.authorization;

import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import org.assertj.core.api.Condition;
import org.assertj.core.api.ThrowingConsumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.event.Level;
import org.slf4j.event.LoggingEvent;
import org.slf4j.helpers.MessageFormatter;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.google.common.reflect.ClassPath;

import io.github.sambarker.logsquelcher.CapturedLogs;
import io.github.sambarker.logsquelcher.LogSquelcherExtension;
import io.github.sambarker.logsquelcher.LoggingEventAssert;

import io.kroxylicious.authorizer.service.Action;
import io.kroxylicious.authorizer.service.AuthorizeResult;
import io.kroxylicious.authorizer.service.Authorizer;
import io.kroxylicious.kafka.common.Uuid;
import io.kroxylicious.kafka.common.message.RequestHeaderData;
import io.kroxylicious.kafka.common.message.RequestHeaderDataJsonConverter;
import io.kroxylicious.kafka.common.message.ResponseHeaderData;
import io.kroxylicious.kafka.common.message.ResponseHeaderDataJsonConverter;
import io.kroxylicious.kafka.common.protocol.ApiKeys;
import io.kroxylicious.kafka.common.protocol.ApiMessage;
import io.kroxylicious.kafka.message.json.VendoredKafkaApiMessageConverter;
import io.kroxylicious.proxy.authentication.Subject;
import io.kroxylicious.proxy.authentication.User;
import io.kroxylicious.proxy.filter.FilterContext;
import io.kroxylicious.proxy.filter.RequestFilterResult;
import io.kroxylicious.proxy.filter.ResponseFilterResult;
import io.kroxylicious.testing.filter.context.MockFilterContext;

import static org.assertj.core.api.Assertions.anyOf;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Fail.fail;
import static org.assertj.core.condition.Not.not;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@ExtendWith(LogSquelcherExtension.class)
@SuppressWarnings("removal") // Subject scheduled for removal
class AuthorizationFilterTest {

    private static final ObjectMapper MAPPER = new ObjectMapper(new YAMLFactory());

    private static final Pattern TEST_RESOURCE_FILTER = Pattern.compile("scenarios/.*\\.yaml");

    static Stream<Arguments> authorization() throws Exception {
        List<ClassPath.ResourceInfo> resources = ClassPath.from(AuthorizationFilterTest.class.getClassLoader()).getResources().stream()
                .filter(ri -> TEST_RESOURCE_FILTER.matcher(ri.getResourceName()).matches()).toList();
        return resources.stream().map(resourceInfo -> {
            try {
                ScenarioDefinition scenarioDefinition = MAPPER.reader().readValue(resourceInfo.asByteSource().read(), ScenarioDefinition.class);
                return Arguments.argumentSet(resourceInfo.getResourceName(), scenarioDefinition);
            }
            catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
    }

    @Test
    void authorizerDoesNotDeclareSupportedResourceTypes() {
        // given
        Subject subject = Subject.anonymous();
        Authorizer mockAuthorizer = mock(Authorizer.class);
        List<Action> actions = List.of(new Action(TopicResource.ALTER_CONFIGS, "resourceA"),
                new Action(TransactionalIdResource.DESCRIBE, "resourceB"));
        AuthorizeResult result = new AuthorizeResult(subject, new ArrayList<>(actions), new ArrayList<>());
        when(mockAuthorizer.authorize(subject, actions)).thenReturn(CompletableFuture.completedFuture(result));
        when(mockAuthorizer.supportedResourceTypes()).thenReturn(Optional.empty());
        AuthorizationFilter filter = new AuthorizationFilter(mockAuthorizer);
        FilterContext filterContext = mock(FilterContext.class);
        when(filterContext.authenticatedSubject()).thenReturn(subject);
        // when
        CompletionStage<AuthorizeResult> authorization = filter.authorization(filterContext, actions);
        // then
        assertThat(authorization).succeedsWithin(Duration.ZERO).satisfies(authorizeResult -> {
            assertThat(authorizeResult.denied()).isEmpty();
            assertThat(authorizeResult.allowed()).containsExactlyElementsOf(actions);
        });
    }

    @Test
    void actionsForUnsupportedResourceTypes() {
        // given
        Subject subject = Subject.anonymous();
        Authorizer mockAuthorizer = mock(Authorizer.class);
        AuthorizeResult result = new AuthorizeResult(subject, new ArrayList<>(), new ArrayList<>());
        when(mockAuthorizer.authorize(subject, List.of())).thenReturn(CompletableFuture.completedFuture(result));
        when(mockAuthorizer.supportedResourceTypes()).thenReturn(Optional.of(Set.of()));
        AuthorizationFilter filter = new AuthorizationFilter(mockAuthorizer);
        FilterContext filterContext = mock(FilterContext.class);
        when(filterContext.authenticatedSubject()).thenReturn(subject);
        List<Action> actions = List.of(new Action(TopicResource.ALTER_CONFIGS, "resourceA"),
                new Action(TransactionalIdResource.DESCRIBE, "resourceB"));
        // when
        CompletionStage<AuthorizeResult> authorization = filter.authorization(filterContext, actions);
        // then
        assertThat(authorization).succeedsWithin(Duration.ZERO).satisfies(authorizeResult -> {
            assertThat(authorizeResult.denied()).isEmpty();
            assertThat(authorizeResult.allowed()).containsExactlyElementsOf(actions);
        });
    }

    @Test
    void actionsForUnsupportedAndSupportedResourceTypes() {
        // given
        Subject subject = Subject.anonymous();
        Authorizer mockAuthorizer = mock(Authorizer.class);
        Action topicAction = new Action(TopicResource.ALTER_CONFIGS, "resourceA");
        List<Action> actions = List.of(topicAction,
                new Action(TransactionalIdResource.DESCRIBE, "resourceB"));
        AuthorizeResult result = new AuthorizeResult(subject, new ArrayList<>(List.of(topicAction)), new ArrayList<>());
        when(mockAuthorizer.authorize(subject, List.of(topicAction))).thenReturn(CompletableFuture.completedFuture(result));
        when(mockAuthorizer.supportedResourceTypes()).thenReturn(Optional.of(Set.of(TopicResource.class)));
        AuthorizationFilter filter = new AuthorizationFilter(mockAuthorizer);
        FilterContext filterContext = mock(FilterContext.class);
        when(filterContext.authenticatedSubject()).thenReturn(subject);
        // when
        CompletionStage<AuthorizeResult> authorization = filter.authorization(filterContext, actions);
        // then
        assertThat(authorization).succeedsWithin(Duration.ZERO).satisfies(authorizeResult -> {
            assertThat(authorizeResult.denied()).isEmpty();
            assertThat(authorizeResult.allowed()).containsExactlyElementsOf(actions);
        });
    }

    @ParameterizedTest
    @MethodSource
    void authorization(ScenarioDefinition definition, CapturedLogs capturedLogs) {
        SimpleAuthorizer authorizer = new SimpleAuthorizer(definition.given().authorizerRules());
        AuthorizationFilter authorizationFilter = new AuthorizationFilter(authorizer);
        ApiKeys apiKeys = definition.metadata().apiKeys();
        short version = definition.metadata().apiVersion();
        short requestHeaderVersion = apiKeys.requestHeaderVersion(version);
        MockUpstream mockUpstream = new MockUpstream(definition.given().mockedUpstreamResponses());

        ApiMessage request = VendoredKafkaApiMessageConverter.requestConverterFor(apiKeys.messageType).reader().apply(definition.when().request(), version);
        RequestHeaderData requestHeader = RequestHeaderDataJsonConverter.read(definition.when().requestHeader(), requestHeaderVersion);

        Map<Uuid, String> topicNames = Optional.ofNullable(definition.given().topicNames()).orElse(Map.of());
        Subject subject = new Subject(new User(definition.when().subject()));
        FilterContext context = MockFilterContext.builder(requestHeader, request)
                .withAuthenticatedSubject(subject)
                .withTopicNames(topicNames)
                .withSendRequestHandler(mockUpstream::sendRequest)
                .build();
        CompletionStage<RequestFilterResult> stage = authorizationFilter.onRequest(apiKeys, version, requestHeader, request, context);
        ScenarioDefinition.RequestError expectedRequestError = definition.then().expectedRequestError();
        if (expectedRequestError != null) {
            assertThat(stage).failsWithin(0, TimeUnit.SECONDS).withThrowableThat()
                    .havingCause().isInstanceOf(expectedRequestError.getCauseType()).withMessage(expectedRequestError.withCauseMessage());
        }
        else {
            handleRequestForward(definition, stage, mockUpstream, subject, topicNames, authorizationFilter, apiKeys, version);
        }
        if (!mockUpstream.isFinished()) {
            throw new IllegalStateException("test has finished, but mock responses are still queued");
        }

        assertOutcomeLogged(capturedLogs, definition.then());
        // we expect that any inflight state pushed during a request is always popped on the corresponding response
        // if it is non-empty then we may have a memory leak
        assertThat(authorizationFilter.inflightState())
                .describedAs("inflight state")
                .isEmpty();
    }

    private static void assertOutcomeLogged(CapturedLogs capturedLogs, ScenarioDefinition.Then then) {
        List<LoggingEvent> actualLogs = capturedLogs.logged(AuthorizationFilter.class);

        if (!(then.isExpectAdditionalLogs() || then.isExpectAuthorizationOutcomeLog())) {
            assertThat(actualLogs).isEmpty();
        }

        var logAssertions = Optional.ofNullable(then.expectAdditionalLogs())
                .stream()
                .flatMap(List::stream)
                .map(eal -> (ThrowingConsumer<LoggingEvent>) event -> LoggingEventAssert.assertThat(event)
                        .hasLevel(eal.level()).messageTemplate().contains(eal.message()))
                .toList();

        var denyCond = new Condition<LoggingEvent>(le -> le.getLevel() == Level.INFO && le.getMessage().contains("Authorization DENY decision"), "a deny decision");
        var allowCond = new Condition<LoggingEvent>(le -> le.getLevel() == Level.DEBUG && le.getMessage().contains("Authorization ALLOW decision"), "an allow decision");
        var nonAuthCond = new Condition<LoggingEvent>(le -> le.getLevel() == Level.DEBUG && le.getMessage().contains("Non-authorizable"), "an non-auth event");

        var authConds = anyOf(denyCond, allowCond, nonAuthCond);
        assertThat(actualLogs).filteredOn(authConds).allSatisfy(event -> {
            if (denyCond.matches(event)) {
                assertThat(event.getKeyValuePairs())
                        .anyMatch(entry -> entry.key.equals("deniedActions"));
            }
            else if (allowCond.matches(event) || nonAuthCond.matches(event)) {
                // intentionally empty
            }
            else {
                // false positive `fail` is annotated `CanIgnoreReturnValue` which is not supposed to trigger the warnings
                // noinspection ResultOfMethodCallIgnored
                fail("unexpected event logged: %s",
                        MessageFormatter.arrayFormat(event.getMessage(), event.getArgumentArray(), event.getThrowable()).getMessage());
            }
        });

        var logAssertionsArray = logAssertions.<ThrowingConsumer<LoggingEvent>> toArray(new ThrowingConsumer[]{});

        assertThat(actualLogs).filteredOn(not(authConds)).satisfiesExactlyInAnyOrder(logAssertionsArray);
    }

    private static void handleRequestForward(ScenarioDefinition definition, CompletionStage<RequestFilterResult> stage, MockUpstream mockUpstream, Subject subject,
                                             Map<Uuid, String> topicNames, AuthorizationFilter authorizationFilter, ApiKeys apiKeys, short version) {
        RequestFilterResult actual = assertThat(stage).succeedsWithin(Duration.ZERO).actual();
        if (actual.drop()) {
            if (!mockUpstream.isFinished()) {
                throw new IllegalStateException("mock upstream still has responses queued, but request was dropped by filter");
            }
            assertThat(definition.then().isExpectRequestDropped()).isTrue();
        }
        else {
            if (!actual.shortCircuitResponse()) {
                if (mockUpstream.isFinished()) {
                    throw new IllegalStateException("mock upstream has no responses queued, but filter forwarded request");
                }
                ApiMessage forwardedMessage = Objects.requireNonNull(actual.message());
                ApiMessage forwardedHeader = Objects.requireNonNull(actual.header());
                MockUpstream.Response response = mockUpstream.respond((RequestHeaderData) forwardedHeader, forwardedMessage);
                if (definition.then().getHasResponse()) {
                    FilterContext responseContext = MockFilterContext.builder(response.header(), response.message())
                            .withAuthenticatedSubject(subject)
                            .withTopicNames(topicNames)
                            .withSendRequestHandler(mockUpstream::sendRequest)
                            .build();
                    CompletionStage<ResponseFilterResult> filterResultCompletionStage = authorizationFilter.onResponse(apiKeys, version, response.header(),
                            response.message(),
                            responseContext);
                    ResponseFilterResult responseResult = assertThat(filterResultCompletionStage).succeedsWithin(Duration.ZERO).actual();
                    if (responseResult.drop() || responseResult.closeConnection()) {
                        assertThat(definition.then().expectedResponse()).isNull();
                        assertThat(definition.then().expectedResponseHeader()).isNull();
                    }
                    else {
                        if (definition.then().expectedResponseVersion() != null) {
                            assertThat(response.responseVersion()).isEqualTo(definition.then().expectedResponseVersion());
                        }

                        String actualMessage = toYaml(
                                VendoredKafkaApiMessageConverter.responseConverterFor(apiKeys.messageType).writer().apply(responseResult.message(), version));
                        ApiMessage header = Objects.requireNonNull(responseResult.header());
                        String actualHeader = toYaml(ResponseHeaderDataJsonConverter.write((ResponseHeaderData) header, apiKeys.responseHeaderVersion(version)));
                        assertThat(actualMessage)
                                .as("Body of response to client")
                                .isEqualTo(toYaml(definition.then().expectedResponse()));
                        assertThat(actualHeader)
                                .as("Header of response to client")
                                .isEqualTo(toYaml(definition.then().expectedResponseHeader()));
                    }
                }
                else {
                    assertThat(response).isNull();
                }
            }
            else {
                if (!mockUpstream.isFinished()) {
                    throw new IllegalStateException("mock upstream still has responses queued, but filter short circuit responded");
                }
                if (definition.then().expectedErrorResponse() != null) {
                    assertThat(actual).isInstanceOfSatisfying(MockFilterContext.MockErrorRequestFilterResult.class,
                            result -> assertThat(result.error()).isEqualTo(definition.then().expectedErrorResponse()));
                }
                else {
                    assertThat(actual)
                            .withFailMessage("request unexpectedly resulted in a short-circuit error response")
                            .isNotInstanceOf(MockFilterContext.MockErrorRequestFilterResult.class);
                    if (definition.then().expectedResponseHeader() != null) {
                        ApiMessage forwardedHeader = Objects.requireNonNull(actual.header());
                        String actualHeader = toYaml(
                                ResponseHeaderDataJsonConverter.write((ResponseHeaderData) forwardedHeader, apiKeys.responseHeaderVersion(version)));
                        assertThat(actualHeader).isEqualTo(toYaml(definition.then().expectedResponseHeader()));
                    }
                    if (definition.then().expectedResponse() != null) {
                        ApiMessage forwardedMessage = Objects.requireNonNull(actual.message());
                        String actualMessage = toYaml(
                                VendoredKafkaApiMessageConverter.responseConverterFor(apiKeys.messageType).writer().apply(forwardedMessage, version));
                        assertThat(actualMessage).isEqualTo(toYaml(definition.then().expectedResponse()));
                    }
                }
            }
        }
    }

    private static String toYaml(Object actualBody) {
        try {
            return MAPPER.writer().writeValueAsString(actualBody);
        }
        catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        }
    }

    @Test
    void shouldSupportApis() {
        EnumSet<ApiKeys> allVersionsSupported = EnumSet.of(ApiKeys.API_VERSIONS,
                ApiKeys.PRODUCE,
                ApiKeys.SASL_HANDSHAKE,
                ApiKeys.SASL_AUTHENTICATE,
                ApiKeys.METADATA,
                ApiKeys.FETCH,
                ApiKeys.FIND_COORDINATOR,
                ApiKeys.ADD_OFFSETS_TO_TXN,
                ApiKeys.END_TXN,
                ApiKeys.LIST_OFFSETS,
                ApiKeys.DESCRIBE_TOPIC_PARTITIONS,
                ApiKeys.CREATE_TOPICS,
                ApiKeys.CREATE_PARTITIONS,
                ApiKeys.DELETE_TOPICS,
                ApiKeys.DELETE_GROUPS,
                ApiKeys.DELETE_RECORDS,
                ApiKeys.DESCRIBE_PRODUCERS,
                ApiKeys.OFFSET_DELETE,
                ApiKeys.OFFSET_COMMIT,
                ApiKeys.OFFSET_FETCH,
                ApiKeys.OFFSET_FOR_LEADER_EPOCH,
                ApiKeys.TXN_OFFSET_COMMIT,
                ApiKeys.JOIN_GROUP,
                ApiKeys.LIST_GROUPS,
                ApiKeys.SYNC_GROUP,
                ApiKeys.DESCRIBE_CONFIGS,
                ApiKeys.ALTER_CONFIGS,
                ApiKeys.INCREMENTAL_ALTER_CONFIGS,
                ApiKeys.CONSUMER_GROUP_DESCRIBE,
                ApiKeys.DESCRIBE_GROUPS,
                ApiKeys.LEAVE_GROUP,
                ApiKeys.DESCRIBE_TRANSACTIONS,
                ApiKeys.HEARTBEAT,
                ApiKeys.LIST_TRANSACTIONS);
        EnumSet<ApiKeys> someVersionsSupported = EnumSet.of(ApiKeys.ADD_PARTITIONS_TO_TXN,
                ApiKeys.CONSUMER_GROUP_HEARTBEAT,
                ApiKeys.INIT_PRODUCER_ID);
        EnumSet<ApiKeys> noVersionsSupported = EnumSet.complementOf(unionOf(allVersionsSupported, someVersionsSupported));
        for (ApiKeys apiKey : allVersionsSupported) {

            assertThat(AuthorizationFilter.isApiSupported(apiKey))
                    .as(apiKey + " is supported")
                    .isTrue();

            for (short apiVersion : apiKey.allVersions()) {
                assertThat(AuthorizationFilter.isApiVersionSupported(apiKey, apiVersion))
                        .as(apiKey + " is supported @v" + apiVersion)
                        .isTrue();
            }

            assertThat(AuthorizationFilter.minSupportedApiVersion(apiKey))
                    .isEqualTo(apiKey.oldestVersion());

            assertThat(AuthorizationFilter.maxSupportedApiVersion(apiKey))
                    .isEqualTo(apiKey.latestVersion());
        }

        for (ApiKeys apiKey : noVersionsSupported) {
            assertThat(AuthorizationFilter.isApiSupported(apiKey))
                    .as(apiKey + " is not supported")
                    .isFalse();

            for (short apiVersion : apiKey.allVersions()) {
                assertThat(AuthorizationFilter.isApiVersionSupported(apiKey, apiVersion))
                        .as(apiKey + " is not supported @v" + apiVersion)
                        .isFalse();
            }

            assertThat(AuthorizationFilter.minSupportedApiVersion(apiKey))
                    .isEqualTo((short) -1);

            assertThat(AuthorizationFilter.maxSupportedApiVersion(apiKey))
                    .isEqualTo((short) -1);
        }
    }

    private static EnumSet<ApiKeys> unionOf(EnumSet<ApiKeys> allVersionsSupported, EnumSet<ApiKeys> someVersionsSupported) {
        var t = EnumSet.copyOf(allVersionsSupported);
        t.addAll(someVersionsSupported);
        return t;
    }
}
