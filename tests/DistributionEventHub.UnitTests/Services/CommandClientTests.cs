using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.UnitTests.Services;

public class CommandClientTests
{
    private readonly Mock<ICommandRequestClient> _requestClientMock;
    private readonly Mock<ILogger<CommandClient<TestRequest>>> _loggerMock;
    private readonly CommandClient<TestRequest> _sut;

    public CommandClientTests()
    {
        _requestClientMock = new Mock<ICommandRequestClient>();
        _loggerMock = new Mock<ILogger<CommandClient<TestRequest>>>();
        _sut = new CommandClient<TestRequest>(_requestClientMock.Object, _loggerMock.Object, "test-cmd");
    }

    [Fact]
    public async Task GetResponse_Success_ReturnsResponseMessage()
    {
        // Arrange
        var request = new TestRequest { Value = "test" };
        var expectedResponse = new TestResponse { Result = "success" };

        _requestClientMock
            .Setup(c => c.RequestAsync<TestRequest, TestResponse>(It.IsAny<CommandTarget>(), request, It.IsAny<CommandRequestOptions>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(expectedResponse);

        // Act
        var result = await _sut.GetResponse<TestResponse>(request, TestContext.Current.CancellationToken);

        // Assert
        result.Should().BeEquivalentTo(expectedResponse);
    }

    [Fact]
    public async Task GetResponse_WithTimeout_UsesProvidedTimeout()
    {
        // Arrange
        var request = new TestRequest { Value = "test" };
        var expectedResponse = new TestResponse { Result = "success" };
        var timeout = TimeSpan.FromSeconds(60);

        _requestClientMock
            .Setup(c => c.RequestAsync<TestRequest, TestResponse>(It.IsAny<CommandTarget>(), request, It.IsAny<CommandRequestOptions>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(expectedResponse);

        // Act
        var result = await _sut.GetResponse<TestResponse>(request, TestContext.Current.CancellationToken, timeout);

        // Assert
        result.Should().BeEquivalentTo(expectedResponse);
        _requestClientMock.Verify(
            c => c.RequestAsync<TestRequest, TestResponse>(It.IsAny<CommandTarget>(), request, It.IsAny<CommandRequestOptions>(), It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task GetResponse_Timeout_ThrowsDistributionTimeoutException()
    {
        // Arrange
        var request = new TestRequest { Value = "test" };
        _requestClientMock
            .Setup(c => c.RequestAsync<TestRequest, TestResponse>(It.IsAny<CommandTarget>(), request, It.IsAny<CommandRequestOptions>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new CommandTimedOutException("TestRequest", TimeSpan.FromSeconds(30)));

        // Act & Assert
        await _sut.Invoking(s => s.GetResponse<TestResponse>(request, TestContext.Current.CancellationToken))
            .Should().ThrowAsync<DistributionTimeoutException>();
    }

    [Fact]
    public async Task GetResponse_GeneralException_ThrowsDistributedOperationFailedException()
    {
        // Arrange
        var request = new TestRequest { Value = "test" };
        _requestClientMock
            .Setup(c => c.RequestAsync<TestRequest, TestResponse>(It.IsAny<CommandTarget>(), request, It.IsAny<CommandRequestOptions>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("Some error"));

        // Act & Assert
        await _sut.Invoking(s => s.GetResponse<TestResponse>(request, TestContext.Current.CancellationToken))
            .Should().ThrowAsync<DistributedOperationFailedException>();
    }

    [Fact]
    public async Task GetResponseWithRetry_SuccessOnFirstAttempt_ReturnsImmediately()
    {
        // Arrange
        var request = new TestRequest { Value = "test" };
        var expectedResponse = new TestResponse { Result = "success" };

        _requestClientMock
            .Setup(c => c.RequestAsync<TestRequest, TestResponse>(It.IsAny<CommandTarget>(), request, It.IsAny<CommandRequestOptions>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(expectedResponse);

        // Act
        var result = await _sut.GetResponseWithRetry<TestResponse>(request, retryCount: 3, cancellationToken: TestContext.Current.CancellationToken);

        // Assert
        result.Should().BeEquivalentTo(expectedResponse);
        _requestClientMock.Verify(
            c => c.RequestAsync<TestRequest, TestResponse>(It.IsAny<CommandTarget>(), request, It.IsAny<CommandRequestOptions>(), It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task GetResponseWithRetry_SuccessOnThirdAttempt_RetriesCorrectly()
    {
        // Arrange
        var request = new TestRequest { Value = "test" };
        var expectedResponse = new TestResponse { Result = "success" };

        var callCount = 0;
        _requestClientMock
            .Setup(c => c.RequestAsync<TestRequest, TestResponse>(It.IsAny<CommandTarget>(), request, It.IsAny<CommandRequestOptions>(), It.IsAny<CancellationToken>()))
            .Returns(() =>
            {
                callCount++;
                if (callCount < 3)
                    throw new CommandTimedOutException("TestRequest", TimeSpan.FromSeconds(30));
                return Task.FromResult(expectedResponse);
            });

        // Act
        var result = await _sut.GetResponseWithRetry<TestResponse>(request, retryCount: 5, cancellationToken: TestContext.Current.CancellationToken);

        // Assert
        result.Should().BeEquivalentTo(expectedResponse);
        callCount.Should().Be(3);
    }

    [Fact]
    public async Task GetResponseWithRetry_AllAttemptsFail_ThrowsAfterRetries()
    {
        // Arrange
        var request = new TestRequest { Value = "test" };
        _requestClientMock
            .Setup(c => c.RequestAsync<TestRequest, TestResponse>(It.IsAny<CommandTarget>(), request, It.IsAny<CommandRequestOptions>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new CommandTimedOutException("TestRequest", TimeSpan.FromSeconds(30)));

        // Act & Assert
        await _sut.Invoking(s => s.GetResponseWithRetry<TestResponse>(request, retryCount: 3, cancellationToken: TestContext.Current.CancellationToken))
            .Should().ThrowAsync<DistributedOperationFailedException>()
            .WithMessage("*failed after 3 retries*");
    }

    [Fact]
    public async Task GetResponseWithRetry_DefaultRetryCount_Is5()
    {
        // Arrange
        var request = new TestRequest { Value = "test" };
        var callCount = 0;
        _requestClientMock
            .Setup(c => c.RequestAsync<TestRequest, TestResponse>(It.IsAny<CommandTarget>(), request, It.IsAny<CommandRequestOptions>(), It.IsAny<CancellationToken>()))
            .Returns(() =>
            {
                callCount++;
                throw new CommandTimedOutException("TestRequest", TimeSpan.FromSeconds(30));
            });

        // Act & Assert
        await _sut.Invoking(s => s.GetResponseWithRetry<TestResponse>(request, cancellationToken: TestContext.Current.CancellationToken))
            .Should().ThrowAsync<DistributedOperationFailedException>();

        callCount.Should().Be(5);
    }

    [Fact]
    public async Task GetResponse_WithCancellationToken_PassesTokenToRequestClient()
    {
        // Arrange
        var request = new TestRequest { Value = "test" };
        var expectedResponse = new TestResponse { Result = "success" };
        var cts = new CancellationTokenSource();

        _requestClientMock
            .Setup(c => c.RequestAsync<TestRequest, TestResponse>(It.IsAny<CommandTarget>(), request, It.IsAny<CommandRequestOptions>(), cts.Token))
            .ReturnsAsync(expectedResponse);

        // Act
        var result = await _sut.GetResponse<TestResponse>(request, cts.Token);

        // Assert
        result.Should().BeEquivalentTo(expectedResponse);
        _requestClientMock.Verify(
            c => c.RequestAsync<TestRequest, TestResponse>(It.IsAny<CommandTarget>(), request, It.IsAny<CommandRequestOptions>(), cts.Token),
            Times.Once);
    }
}

// Test DTOs
public record TestRequest
{
    public string Value { get; init; } = null!;
}

public record TestResponse
{
    public string Result { get; init; } = null!;
}
