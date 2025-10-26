from docstream.services.pii import find_pii_spans

def test_email_detect():
    text = "Contact me at jane.doe@example.com or 555-123-4567"
    spans = list(find_pii_spans(text))
    labels = {l for (l, s, e) in spans}
    assert "EMAIL" in labels
    assert "PHONE" in labels
