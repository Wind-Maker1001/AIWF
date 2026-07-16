using System.Text.Json.Nodes;
using AIWF.Native.Runtime;
using Microsoft.UI.Xaml;
using Microsoft.UI.Xaml.Controls;

namespace AIWF.Native;

public sealed partial class MainWindow
{
    private async void OnHealthClick(object sender, RoutedEventArgs e)
    {
        SyncViewModelFromInputs();
        await SetBusyAsync(true, "Checking desktop runtime health...", InlineStatusTone.Busy);
        try
        {
            var response = await _runtime.CheckHealthAsync(ApiKeyTextBox.Text.Trim());
            RawResponseTextBox.Text = PrettyJson(response.Body);
            RunReferenceTextBlock.Text = response.IsSuccessStatusCode
                ? "Desktop runtime is ready."
                : "Desktop runtime is unavailable.";
            SetInlineStatus(
                response.IsSuccessStatusCode
                    ? "Runtime health check passed."
                    : $"Runtime health check failed: {(int)response.StatusCode}",
                response.IsSuccessStatusCode ? InlineStatusTone.Success : InlineStatusTone.Error);
        }
        catch (Exception ex)
        {
            SetInlineStatus($"Health check error: {ex.Message}", InlineStatusTone.Error);
        }
        finally
        {
            await SetBusyAsync(false, StatusTextBlock.Text, InferToneFromStatus());
        }
    }

    private sealed record PrecheckRequestInput(string ApiKey, JsonObject Payload);

    private PrecheckRequestInput CollectPrecheckRequestInput() =>
        new(ApiKeyTextBox.Text.Trim(), BuildCleaningPrecheckPayload());

    private bool ValidatePrecheckInputs(out string message)
    {
        ResetValidationVisuals();
        var hasError = string.IsNullOrWhiteSpace(InputCsvTextBox.Text);
        SetInputError(InputCsvTextBox, hasError);
        message = hasError ? "预检需要输入路径。" : string.Empty;
        return !hasError;
    }

    private async void OnPrecheckCleaningClick(object sender, RoutedEventArgs e)
    {
        SyncViewModelFromInputs();
        if (!ValidatePrecheckInputs(out var validationMessage))
        {
            SetInlineStatus(validationMessage, InlineStatusTone.Error);
            return;
        }

        await SetBusyAsync(true, "Submitting cleaning precheck request...", InlineStatusTone.Busy);
        try
        {
            RunReferenceTextBlock.Text = "Preparing precheck...";
            var input = CollectPrecheckRequestInput();
            var response = await _runtime.PrecheckCleaningAsync(input.ApiKey, input.Payload);
            RawResponseTextBox.Text = PrettyJson(response.ToJsonString());
            var presentation = CleaningPrecheckPresenter.Create(response);
            RunReferenceTextBlock.Text = presentation.ReferenceText;
            SetInlineStatus(
                presentation.StatusText,
                presentation.Action switch
                {
                    "allow" => InlineStatusTone.Success,
                    "block" => InlineStatusTone.Error,
                    _ => InlineStatusTone.Neutral,
                });
            SetActiveSection(NavSection.Results);
        }
        catch (Exception ex)
        {
            RunReferenceTextBlock.Text = "Precheck request failed. Check runtime status.";
            SetInlineStatus($"Precheck request error: {ex.Message}", InlineStatusTone.Error);
        }
        finally
        {
            await SetBusyAsync(false, StatusTextBlock.Text, InferToneFromStatus());
        }
    }

    private void SyncViewModelFromInputs()
    {
        _viewModel.JobId = JobIdTextBox.Text.Trim();
    }

    private JsonObject BuildCleaningPrecheckPayload()
    {
        var input = new CleaningPrecheckPayloadInput(
            InputCsvTextBox.Text.Trim(),
            CleaningTemplateTextBox.Text.Trim());
        return RunPayloadBuilder.BuildCleaningPrecheckPayload(input);
    }

    private static string ReadComboValue(ComboBox comboBox)
    {
        if (comboBox.SelectedItem is ComboBoxItem item && item.Content is string value)
        {
            return value;
        }

        return comboBox.SelectedValue?.ToString() ?? string.Empty;
    }

    private Task SetBusyAsync(bool busy, string message, InlineStatusTone tone)
    {
        HealthButton.IsEnabled = !busy;
        PrecheckCleaningButton.IsEnabled = !busy;
        QuickHealthButton.IsEnabled = !busy;
        QuickPrecheckButton.IsEnabled = !busy;
        SetInlineStatus(message, tone);
        return Task.CompletedTask;
    }
}
